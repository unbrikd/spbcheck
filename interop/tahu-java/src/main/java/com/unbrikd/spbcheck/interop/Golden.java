package com.unbrikd.spbcheck.interop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet;
import org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder;
import org.eclipse.tahu.message.model.PropertyValue;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.model.MetricDataTypeMap;

/**
 * Converts between Tahu payloads and the spbcheck golden JSON form (docs/golden.md).
 *
 * <p>
 * Datatype names are upper case (INT8, UINT64, ...). Bytes are {"base64": ...}, non-finite floats are
 * {"float": "nan" | "inf" | "-inf"}, integers are exact. An array is a JSON list of these forms.
 */
final class Golden {

	private static final ObjectMapper JSON = new ObjectMapper();
	private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

	private Golden() {
	}

	/**
	 * Prints {"file": ..., "payload": {...}} or {"file": ..., "error": ...} per file. With
	 * {@code --datatypes FILE} first, metrics without a wire datatype take theirs from that
	 * map ({"aliases": {"1": "FLOAT"}, "names": {...}}), as from a birth.
	 */
	static void decode(String[] args) throws IOException {
		MetricDataTypeMap types = null;
		String[] files = args;
		if (args.length >= 2 && args[0].equals("--datatypes")) {
			types = datatypes(Path.of(args[1]));
			files = java.util.Arrays.copyOfRange(args, 2, args.length);
		}
		for (String file : files) {
			ObjectNode line = NODES.objectNode().put("file", Path.of(file).getFileName().toString());
			try {
				byte[] data = Files.readAllBytes(Path.of(file));
				SparkplugBPayload payload = new SparkplugBPayloadDecoder().buildFromByteArray(data, types);
				line.set("payload", toJson(payload));
				// Tahu drops metrics it cannot decode instead of failing; report that explicitly.
				int wire = org.eclipse.tahu.protobuf.SparkplugBProto.Payload.parseFrom(data).getMetricsCount();
				if (wire != payload.getMetrics().size()) {
					line.put("dropped_metrics", wire - payload.getMetrics().size());
				}
			} catch (Exception e) {
				line.put("error", e.getClass().getSimpleName() + ": " + e.getMessage());
			}
			System.out.println(JSON.writeValueAsString(line));
		}
	}

	/** Encodes each IN/*.json case with Tahu into OUT/*.bin. */
	static void encode(Path in, Path out) throws Exception {
		Files.createDirectories(out);
		try (Stream<Path> files = Files.list(in)) {
			for (Path file : files.filter(p -> p.toString().endsWith(".json")).sorted().toList()) {
				JsonNode node = JSON.readTree(file.toFile());
				if (!node.has("metrics")) {
					continue; // not a payload case (e.g. invalid.json)
				}
				String name = file.getFileName().toString().replaceAll("\\.json$", ".bin");
				try {
					Files.write(out.resolve(name), new SparkplugBPayloadEncoder().getBytes(fromJson(node), false));
				} catch (Exception e) {
					// Reported, not fatal: the test lists the cases Tahu can't encode.
					System.out.println(name + ": " + e.getClass().getSimpleName() + ": " + e.getMessage());
				}
			}
		}
	}

	// -- Tahu -> JSON ----------------------------------------------------------------------------

	static ObjectNode toJson(SparkplugBPayload payload) {
		ObjectNode result = NODES.objectNode();
		if (payload.getTimestamp() != null) {
			result.put("timestamp", payload.getTimestamp().getTime());
		}
		if (payload.getSeq() != null) {
			result.put("seq", payload.getSeq());
		}
		if (payload.getUuid() != null) {
			result.put("uuid", payload.getUuid());
		}
		if (payload.getBody() != null) {
			result.set("body", bytes(payload.getBody()));
		}
		result.set("metrics", metrics(payload.getMetrics()));
		return result;
	}

	private static ArrayNode metrics(List<Metric> source) {
		ArrayNode metrics = NODES.arrayNode();
		for (Metric metric : source) {
			ObjectNode item = metrics.addObject();
			if (metric.getName() != null) {
				item.put("name", metric.getName());
			}
			if (metric.getAlias() != null) {
				item.put("alias", metric.getAlias());
			}
			if (metric.getDataType() != null) {
				item.put("datatype", metric.getDataType().toString().toUpperCase());
			}
			if (metric.getTimestamp() != null) {
				item.put("timestamp", metric.getTimestamp().getTime());
			}
			if (metric.isNull()) {
				item.put("is_null", true);
			} else {
				item.set("value", value(metric.getDataType(), metric.getValue()));
				if (metric.getValue() instanceof org.eclipse.tahu.message.model.File file) {
					item.putObject("metadata").put("file_name", file.getFileName());
				}
			}
			if (Boolean.TRUE.equals(metric.isHistorical())) {
				item.put("is_historical", true);
			}
			if (Boolean.TRUE.equals(metric.isTransient())) {
				item.put("is_transient", true);
			}
			PropertySet properties = metric.getProperties();
			if (properties != null && !properties.getNames().isEmpty()) {
				item.set("properties", propertySet(properties).get("set"));
			}
		}
		return metrics;
	}

	/** {"set": {...}} with sorted keys; see property(). */
	private static ObjectNode propertySet(PropertySet set) {
		ObjectNode result = NODES.objectNode();
		ObjectNode items = result.putObject("set");
		for (String key : set.getNames().stream().sorted().toList()) {
			items.set(key, property(set.getPropertyValue(key)));
		}
		return result;
	}

	/**
	 * Boolean, Int64, Double and String plain; a PropertySet {"set": ...}, a PropertySetList
	 * {"sets": [...]}; other types and nulls {"type": "INT32", "value": ...}.
	 */
	private static JsonNode property(PropertyValue<?> property) {
		PropertyDataType type = property.getType();
		Object value = property.getValue();
		if (value instanceof PropertySet set) {
			return propertySet(set);
		}
		if (value instanceof List<?> list) {
			ObjectNode result = NODES.objectNode();
			ArrayNode sets = result.putArray("sets");
			for (Object item : list) {
				sets.add(propertySet((PropertySet) item).get("set"));
			}
			return result;
		}
		boolean plain = value != null && (type == PropertyDataType.Boolean || type == PropertyDataType.Int64
				|| type == PropertyDataType.Double || type == PropertyDataType.String);
		if (plain) {
			return plain(value);
		}
		ObjectNode typed = NODES.objectNode().put("type", type.toString().toUpperCase());
		typed.set("value", value == null ? NODES.nullNode() : value(null, value));
		return typed;
	}

	private static JsonNode value(MetricDataType type, Object value) {
		if (value instanceof org.eclipse.tahu.message.model.File file) {
			return bytes(file.getBytes());
		}
		if (value instanceof org.eclipse.tahu.message.model.DataSet table) {
			ObjectNode result = NODES.objectNode();
			table.getColumnNames().forEach(result.putArray("columns")::add);
			ArrayNode types = result.putArray("types");
			table.getTypes().forEach(t -> types.add(t.toString().toUpperCase()));
			ArrayNode rows = result.putArray("rows");
			for (List<Object> row : table.getRowsAsLists()) {
				ArrayNode cells = rows.addArray();
				row.forEach(cell -> cells.add(value(null, cell)));
			}
			return result;
		}
		if (value instanceof org.eclipse.tahu.message.model.Template template) {
			ObjectNode result = NODES.objectNode().put("is_definition", template.isDefinition());
			if (!template.isDefinition()) result.put("template_ref", template.getTemplateRef());
			if (template.getVersion() != null && !template.getVersion().isEmpty()) result.put("version", template.getVersion());
			for (var p : template.getParameters()) {
				ObjectNode param = result.withArray("parameters").addObject().put("name", p.getName())
					.put("datatype", p.getType().toString().toUpperCase());
				if (p.getValue() != null) param.set("value", value(null, p.getValue()));
			}
			result.set("metrics", metrics(template.getMetrics()));
			return result;
		}
		if (value instanceof Object[] items) {
			ArrayNode list = NODES.arrayNode();
			for (Object item : items) {
				list.add(value(null, item));
			}
			return list;
		}
		if (value instanceof Date date) {
			return NODES.numberNode(date.getTime());
		}
		if (type == MetricDataType.UInt8 || type == MetricDataType.Int8 || type == MetricDataType.Int16) {
			return NODES.numberNode(((Number) value).longValue());
		}
		return plain(value);
	}

	private static JsonNode plain(Object value) {
		if (value == null) {
			return NODES.nullNode();
		}
		if (value instanceof byte[] data) {
			return bytes(data);
		}
		if (value instanceof Float f) {
			return f.isNaN() || f.isInfinite() ? special(f.doubleValue()) : NODES.numberNode(f.doubleValue());
		}
		if (value instanceof Double d) {
			return d.isNaN() || d.isInfinite() ? special(d) : NODES.numberNode(d);
		}
		if (value instanceof BigInteger big) {
			return NODES.numberNode(big);
		}
		if (value instanceof Number number) {
			return NODES.numberNode(number.longValue());
		}
		if (value instanceof Boolean bool) {
			return NODES.booleanNode(bool);
		}
		return NODES.textNode(value.toString());
	}

	private static ObjectNode special(double value) {
		return NODES.objectNode().put("float", Double.isNaN(value) ? "nan" : value > 0 ? "inf" : "-inf");
	}

	private static ObjectNode bytes(byte[] data) {
		return NODES.objectNode().put("base64", Base64.getEncoder().encodeToString(data));
	}

	// -- JSON -> Tahu ----------------------------------------------------------------------------

	static SparkplugBPayload fromJson(JsonNode node) throws Exception {
		SparkplugBPayload payload = new SparkplugBPayload.SparkplugBPayloadBuilder().createPayload();
		if (node.has("timestamp")) {
			payload.setTimestamp(new Date(node.get("timestamp").asLong()));
		}
		if (node.has("seq")) {
			payload.setSeq(node.get("seq").asLong());
		}
		if (node.has("uuid")) {
			payload.setUuid(node.get("uuid").asText());
		}
		for (JsonNode item : node.get("metrics")) {
			MetricDataType type = datatype(item.get("datatype").asText());
			Object value = item.path("is_null").asBoolean(false) ? null : toJava(type, item.get("value"));
			MetricBuilder builder = new MetricBuilder(item.has("name") ? item.get("name").asText() : null, type, value)
					.timestamp(item.has("timestamp") ? new Date(item.get("timestamp").asLong()) : null);
			if (item.has("alias")) {
				builder.alias(item.get("alias").asLong());
			}
			if (item.path("is_historical").asBoolean(false)) {
				builder.isHistorical(true);
			}
			if (item.path("is_transient").asBoolean(false)) {
				builder.isTransient(true);
			}
			if (item.has("properties")) {
				builder.properties(propertySet(item.get("properties")));
			}
			payload.addMetric(builder.createMetric());
		}
		return payload;
	}

	private static PropertySet propertySet(JsonNode items) throws Exception {
		PropertySetBuilder props = new PropertySetBuilder();
		Iterator<Map.Entry<String, JsonNode>> fields = items.fields();
		while (fields.hasNext()) {
			Map.Entry<String, JsonNode> field = fields.next();
			props.addProperty(field.getKey(), property(field.getValue()));
		}
		return props.createPropertySet();
	}

	private static PropertyValue<PropertyDataType> property(JsonNode value) throws Exception {
		if (value.isObject() && value.has("set")) {
			return new PropertyValue<>(PropertyDataType.PropertySet, propertySet(value.get("set")));
		}
		if (value.isObject() && value.has("sets")) {
			List<PropertySet> sets = new java.util.ArrayList<>();
			for (JsonNode item : value.get("sets")) {
				sets.add(propertySet(item));
			}
			return new PropertyValue<>(PropertyDataType.PropertySetList, sets);
		}
		if (value.isObject() && value.has("type")) {
			String name = value.get("type").asText();
			PropertyDataType type = null;
			for (PropertyDataType candidate : List.of(PropertyDataType.Int8, PropertyDataType.Int16,
					PropertyDataType.Int32, PropertyDataType.Int64, PropertyDataType.UInt8, PropertyDataType.UInt16,
					PropertyDataType.UInt32, PropertyDataType.UInt64, PropertyDataType.Float, PropertyDataType.Double,
					PropertyDataType.Boolean, PropertyDataType.String, PropertyDataType.DateTime,
					PropertyDataType.Text)) {
				if (candidate.toString().equalsIgnoreCase(name)) {
					type = candidate;
				}
			}
			if (type == null) {
				throw new IllegalArgumentException("Tahu has no property type " + name);
			}
			JsonNode item = value.get("value");
			return new PropertyValue<>(type, item.isNull() ? null : toJava(datatype(name), item));
		}
		if (value.isBoolean()) {
			return new PropertyValue<>(PropertyDataType.Boolean, value.asBoolean());
		}
		if (value.isIntegralNumber()) {
			return new PropertyValue<>(PropertyDataType.Int64, value.asLong());
		}
		if (value.isNumber() || value.isObject() && value.has("float")) {
			return new PropertyValue<>(PropertyDataType.Double, (Double) toJava(MetricDataType.Double, value));
		}
		return new PropertyValue<>(PropertyDataType.String, value.asText());
	}

	private static Object toJava(MetricDataType type, JsonNode value) {
		Class<?> element = type.getClazz().getComponentType();
		if (element != null && element != byte.class) {
			// An array: each element as the scalar of the same name without "Array".
			MetricDataType scalar = datatype(type.toString().replaceAll("Array$", ""));
			Object items = java.lang.reflect.Array.newInstance(element, value.size());
			for (int i = 0; i < value.size(); i++) {
				java.lang.reflect.Array.set(items, i, toJava(scalar, value.get(i)));
			}
			return items;
		}
		if (value.isObject() && value.has("base64")) {
			return Base64.getDecoder().decode(value.get("base64").asText());
		}
		double special = Double.NaN;
		boolean isSpecial = value.isObject() && value.has("float");
		if (isSpecial) {
			special = switch (value.get("float").asText()) {
				case "inf" -> Double.POSITIVE_INFINITY;
				case "-inf" -> Double.NEGATIVE_INFINITY;
				default -> Double.NaN;
			};
		}
		String name = type.toString();
		return switch (name) {
			case "Int8" -> (byte) value.asInt();
			case "Int16" -> (short) value.asInt();
			case "Int32" -> value.asInt();
			case "Int64" -> value.asLong();
			case "UInt8" -> (short) value.asInt();
			case "UInt16" -> value.asInt();
			case "UInt32" -> value.asLong();
			case "UInt64" -> value.bigIntegerValue();
			case "Float" -> isSpecial ? (float) special : (float) value.asDouble();
			case "Double" -> isSpecial ? special : value.asDouble();
			case "Boolean" -> value.asBoolean();
			case "DateTime" -> new Date(value.asLong());
			case "String", "Text", "UUID" -> value.asText();
			default -> throw new IllegalArgumentException("unsupported golden datatype " + name);
		};
	}

	private static MetricDataTypeMap datatypes(Path file) throws IOException {
		JsonNode node = JSON.readTree(file.toFile());
		MetricDataTypeMap map = new MetricDataTypeMap();
		node.get("aliases").fields()
				.forEachRemaining(e -> map.addMetricDataType(Long.valueOf(e.getKey()), datatype(e.getValue().asText())));
		node.get("names").fields()
				.forEachRemaining(e -> map.addMetricDataType(e.getKey(), datatype(e.getValue().asText())));
		return map;
	}

	private static MetricDataType datatype(String upper) {
		for (MetricDataType type : List.of(MetricDataType.Int8, MetricDataType.Int16, MetricDataType.Int32,
				MetricDataType.Int64, MetricDataType.UInt8, MetricDataType.UInt16, MetricDataType.UInt32,
				MetricDataType.UInt64, MetricDataType.Float, MetricDataType.Double, MetricDataType.Boolean,
				MetricDataType.String, MetricDataType.DateTime, MetricDataType.Text, MetricDataType.UUID,
				MetricDataType.Bytes, MetricDataType.Int8Array, MetricDataType.Int16Array,
				MetricDataType.Int32Array, MetricDataType.Int64Array, MetricDataType.UInt8Array,
				MetricDataType.UInt16Array, MetricDataType.UInt32Array, MetricDataType.UInt64Array,
				MetricDataType.FloatArray, MetricDataType.DoubleArray, MetricDataType.BooleanArray,
				MetricDataType.StringArray, MetricDataType.DateTimeArray)) {
			if (type.toString().equalsIgnoreCase(upper)) {
				return type;
			}
		}
		throw new IllegalArgumentException("unknown datatype " + upper);
	}
}
