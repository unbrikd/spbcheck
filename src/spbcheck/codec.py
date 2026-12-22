"""Sparkplug B payload model and protobuf codec, independent of Eclipse Tahu.

It uses only the specification's `sparkplug_b.proto`.
Value encoding follows Sparkplug 3.0 section 6.4.16: signed integers travel as
two's complement in the unsigned protobuf field of their width.
"""

from __future__ import annotations

import base64
import math
import struct
import tomllib
from dataclasses import dataclass, field, fields
from enum import IntEnum
from pathlib import Path
from typing import Any

from google.protobuf.message import DecodeError

from spbcheck.proto import sparkplug_b_pb2 as pb


class DataType(IntEnum):
    UNKNOWN = 0
    INT8 = 1
    INT16 = 2
    INT32 = 3
    INT64 = 4
    UINT8 = 5
    UINT16 = 6
    UINT32 = 7
    UINT64 = 8
    FLOAT = 9
    DOUBLE = 10
    BOOLEAN = 11
    STRING = 12
    DATETIME = 13
    TEXT = 14
    UUID = 15
    DATASET = 16
    BYTES = 17
    FILE = 18
    TEMPLATE = 19
    INT8ARRAY = 22
    INT16ARRAY = 23
    INT32ARRAY = 24
    INT64ARRAY = 25
    UINT8ARRAY = 26
    UINT16ARRAY = 27
    UINT32ARRAY = 28
    UINT64ARRAY = 29
    FLOATARRAY = 30
    DOUBLEARRAY = 31
    BOOLEANARRAY = 32
    STRINGARRAY = 33
    DATETIMEARRAY = 34


ARRAY_TYPES = frozenset(t for t in DataType if t >= DataType.INT8ARRAY)

#: Every datatype spbcheck reads and writes values of.
VALUE_TYPES = frozenset(DataType) - {DataType.UNKNOWN}

SCALAR_TYPES = VALUE_TYPES - ARRAY_TYPES - {DataType.DATASET, DataType.TEMPLATE, DataType.FILE}

#: Fixed-width arrays (Sparkplug 3.0, 6.4.16, Array Types): the element's datatype and its
#: little-endian `struct` format. BooleanArray and StringArray have their own forms.
_ARRAY_ELEMENTS: dict[DataType, tuple[DataType, str]] = {
    DataType.INT8ARRAY: (DataType.INT8, "b"),
    DataType.INT16ARRAY: (DataType.INT16, "h"),
    DataType.INT32ARRAY: (DataType.INT32, "i"),
    DataType.INT64ARRAY: (DataType.INT64, "q"),
    DataType.UINT8ARRAY: (DataType.UINT8, "B"),
    DataType.UINT16ARRAY: (DataType.UINT16, "H"),
    DataType.UINT32ARRAY: (DataType.UINT32, "I"),
    DataType.UINT64ARRAY: (DataType.UINT64, "Q"),
    DataType.FLOATARRAY: (DataType.FLOAT, "f"),
    DataType.DOUBLEARRAY: (DataType.DOUBLE, "d"),
    DataType.DATETIMEARRAY: (DataType.DATETIME, "Q"),
}

_INT_RANGES: dict[DataType, tuple[int, int]] = {
    DataType.INT8: (-(2**7), 2**7 - 1),
    DataType.INT16: (-(2**15), 2**15 - 1),
    DataType.INT32: (-(2**31), 2**31 - 1),
    DataType.INT64: (-(2**63), 2**63 - 1),
    DataType.UINT8: (0, 2**8 - 1),
    DataType.UINT16: (0, 2**16 - 1),
    DataType.UINT32: (0, 2**32 - 1),
    DataType.UINT64: (0, 2**64 - 1),
    DataType.DATETIME: (0, 2**64 - 1),
}
_INT32_FIELD = {
    DataType.INT8,
    DataType.INT16,
    DataType.INT32,
    DataType.UINT8,
    DataType.UINT16,
    DataType.UINT32,
}
_STRING_TYPES = {DataType.STRING, DataType.TEXT, DataType.UUID}

#: An array's elements: ints, floats (Float/DoubleArray), bools or strs; DateTimeArray
#: holds epoch milliseconds.
ArrayValue = list[int] | list[float] | list[bool] | list[str]

Value = int | float | bool | str | bytes | ArrayValue | dict[str, Any] | None

#: Property Value Data Types beyond the basic ones (Sparkplug 3.0, 6.4.16).
PROPERTY_SET = 20
PROPERTY_SET_LIST = 21
#: The basic types a property value may have.
PROPERTY_SCALARS = frozenset(DataType(t) for t in range(1, 16))
PROPERTY_TYPES = PROPERTY_SCALARS | {PROPERTY_SET, PROPERTY_SET_LIST}
_PROPERTY_TYPE_NAMES = {
    **{int(t): t.name for t in PROPERTY_SCALARS},
    PROPERTY_SET: "PROPERTYSET",
    PROPERTY_SET_LIST: "PROPERTYSETLIST",
}
#: The type a plain Python property value is encoded as.
_PLAIN_PROPERTY = {
    bool: DataType.BOOLEAN,
    int: DataType.INT64,
    float: DataType.DOUBLE,
    str: DataType.STRING,
}


@dataclass(frozen=True)
class Typed:
    """A property value whose type a plain value would not give (Int32 for `Quality`,
    say), or a typed null (`value` None). `datatype` is a basic type, PROPERTY_SET or
    PROPERTY_SET_LIST (null only).

    Other property values: bool, int, float and str are Boolean, Int64, Double and
    String; a dict is a PropertySet and a list of dicts a PropertySetList."""

    datatype: int
    value: Any


@dataclass(frozen=True)
class DecodeLimits:
    """Decode limits you choose, not Sparkplug rules: they bound what one received
    message may cost. There are none by default; `load_limits` reads them from a file.

    - `frame`: encoded payload size in bytes.
    - `metrics`: metrics in the payload.
    - `properties`: keys in one PropertySet.
    - `depth`: PropertySet nesting; a metric's own properties are depth 1.
    - `value_bytes`: UTF-8 bytes of any string value, or bytes of any bytes value (arrays
      included), in metrics, properties, `uuid` and `body`.
    - `name_bytes`: UTF-8 bytes of a metric name or property key.
    """

    frame: int
    metrics: int
    properties: int
    depth: int
    value_bytes: int
    name_bytes: int


def load_limits(path: Path) -> DecodeLimits:
    """Read decode limits from a TOML file that sets every `DecodeLimits` field to a
    positive integer, e.g. `frame = 262144`. Raises ValueError on any other content."""
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        raise ValueError(f"{path}: {error}") from error
    names = [item.name for item in fields(DecodeLimits)]
    missing = [name for name in names if name not in document]
    unknown = sorted(set(document) - set(names))
    if missing:
        raise ValueError(f"{path}: missing {', '.join(missing)}")
    if unknown:
        raise ValueError(f"{path}: unknown {', '.join(unknown)}")
    for name in names:
        value = document[name]
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise ValueError(f"{path}: {name} must be a positive integer, not {value!r}")
    return DecodeLimits(**document)


class CodecError(ValueError):
    """The payload or metric cannot be represented or decoded."""


@dataclass
class Metric:
    name: str | None = None
    alias: int | None = None
    datatype: DataType | None = None
    value: Value = None
    timestamp: int | None = None
    is_null: bool = False
    is_historical: bool = False
    is_transient: bool = False
    properties: dict[str, Any] = field(default_factory=dict[str, Any])
    metadata: dict[str, Any] = field(default_factory=dict[str, Any])
    #: Decoder facts used by the session checks; not part of the value model.
    datatype_on_wire: bool = field(default=False, compare=False, repr=False)
    #: Every property, nested ones too: (path, PropertyValue.type or None if absent,
    #: value field name or None). A path is `key`, `key/sub` or `key[0]/sub`.
    property_wire: list[tuple[str, int | None, str | None]] = field(
        default_factory=list[tuple[str, int | None, str | None]], compare=False, repr=False
    )


@dataclass
class Payload:
    timestamp: int | None = None
    seq: int | None = None
    uuid: str | None = None
    body: bytes | None = None
    metrics: list[Metric] = field(default_factory=list[Metric])


def _check_int(datatype: DataType, value: Value) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CodecError(f"{datatype.name} needs an int, got {type(value).__name__}")
    low, high = _INT_RANGES[datatype]
    if not low <= value <= high:
        raise CodecError(f"{value} is outside {datatype.name} [{low}, {high}]")
    return value


def _signed(raw: int, bits: int) -> int:
    raw &= (1 << bits) - 1
    return raw - (1 << bits) if raw >> (bits - 1) else raw


_BITS = {DataType.INT8: 8, DataType.INT16: 16, DataType.INT32: 32, DataType.INT64: 64}


def _encode_array(datatype: DataType, value: Value) -> bytes:
    """An array's `bytes_value` (Sparkplug 3.0, 6.4.16, Array Types)."""
    if not isinstance(value, list):
        raise CodecError(f"{datatype.name} needs a list")
    items: list[Any] = value
    if datatype is DataType.BOOLEANARRAY:
        if not all(isinstance(item, bool) for item in items):
            raise CodecError("BooleanArray needs bools")
        bits = bytearray((len(items) + 7) // 8)
        for index, item in enumerate(items):
            if item:
                bits[index // 8] |= 0x80 >> (index % 8)
        return struct.pack("<I", len(items)) + bytes(bits)
    if datatype is DataType.STRINGARRAY:
        if not all(isinstance(item, str) for item in items):
            raise CodecError("StringArray needs strs")
        if any("\0" in item for item in items):
            raise CodecError("a StringArray string can't contain NUL")
        return b"".join(item.encode("utf-8") + b"\0" for item in items)
    element, form = _ARRAY_ELEMENTS[datatype]
    try:
        if element in _INT_RANGES:
            numbers: list[int | float] = [_check_int(element, item) for item in items]
        elif all(isinstance(item, int | float) and not isinstance(item, bool) for item in items):
            numbers = [float(item) for item in items]
        else:
            raise CodecError(f"{datatype.name} needs numbers")
        return struct.pack(f"<{len(numbers)}{form}", *numbers)
    except OverflowError as error:
        raise CodecError(f"{datatype.name}: {error}") from error


def _decode_array(datatype: DataType, data: bytes) -> ArrayValue:
    if datatype is DataType.BOOLEANARRAY:
        if len(data) < 4:
            raise CodecError("BooleanArray has no 4-byte count")
        (count,) = struct.unpack_from("<I", data)
        size = 4 + (count + 7) // 8
        if len(data) != size:
            raise CodecError(f"BooleanArray of {count} values needs {size} bytes, has {len(data)}")
        return [bool(data[4 + i // 8] & (0x80 >> (i % 8))) for i in range(count)]
    if datatype is DataType.STRINGARRAY:
        if not data:
            return []
        if not data.endswith(b"\0"):
            raise CodecError("StringArray does not end with a NUL")
        try:
            return [part.decode("utf-8") for part in data[:-1].split(b"\0")]
        except UnicodeDecodeError as error:
            raise CodecError(f"StringArray is not UTF-8: {error}") from error
    form = _ARRAY_ELEMENTS[datatype][1]
    width = struct.calcsize(form)
    if len(data) % width:
        raise CodecError(f"{datatype.name} of {len(data)} bytes is not whole {width}-byte values")
    return list(struct.unpack(f"<{len(data) // width}{form}", data))


_Field = (
    pb.Payload.Metric
    | pb.Payload.PropertyValue
    | pb.Payload.DataSet.DataSetValue
    | pb.Payload.Template.Parameter
)


def _basic(raw: int | str) -> DataType:
    try:
        result = DataType[raw] if isinstance(raw, str) else DataType(raw)
    except (KeyError, ValueError):
        raise CodecError(f"unknown basic type {raw!r}") from None
    if result not in PROPERTY_SCALARS:
        raise CodecError(f"invalid basic type {result.name}")
    return result


def _encode_structure(target: pb.Payload.Metric, datatype: DataType, value: dict[str, Any]) -> None:
    try:
        if datatype == DataType.DATASET:
            table = target.dataset_value
            if set(value) != {"columns", "types", "rows"} or not all(
                isinstance(v, list) for v in value.values()
            ):
                raise CodecError("DataSet requires columns, types and rows")
            table.columns.extend(value["columns"])
            table.types.extend(_basic(t) for t in value["types"])
            table.num_of_columns = len(table.columns)
            if not table.types or len(table.types) != len(table.columns):
                raise CodecError("DataSet column count mismatch")
            for row in value["rows"]:
                if len(row) != len(table.types) or not isinstance(row, list):
                    raise CodecError("DataSet row width mismatch")
                cells = table.rows.add().elements
                for index, kind in enumerate(table.types):
                    _encode_value(cells.add(), _basic(kind), value_from_json(row[index]))
        else:
            template = target.template_value
            if set(value) - {
                "version",
                "is_definition",
                "template_ref",
                "metrics",
                "parameters",
            } or not isinstance(value.get("is_definition"), bool):
                raise CodecError("invalid Template fields")
            template.is_definition = value["is_definition"]
            if "version" in value:
                template.version = value["version"]
            if "template_ref" in value:
                template.template_ref = value["template_ref"]
            for param in value.get("parameters", []):
                kind = _basic(param["datatype"])
                p = template.parameters.add(name=param["name"], type=kind)
                if "value" in param:
                    _encode_value(p, kind, value_from_json(param["value"]))
            members = payload_from_json({"metrics": value["metrics"]})
            template.metrics.extend(_encode_payload(members, False).metrics)
            _check_template(template)
    except (KeyError, AttributeError, TypeError, ValueError, OverflowError) as error:
        raise CodecError(f"{datatype.name}: {error}") from error


def _check_template(t: pb.Payload.Template) -> None:
    if not t.HasField("is_definition") or (
        t.HasField("template_ref") if t.is_definition else not t.template_ref
    ):
        raise CodecError("Template needs is_definition and only instances need a reference")
    for names in ([m.name for m in t.metrics], [p.name for p in t.parameters]):
        if any(not name for name in names) or len(names) != len(set(names)):
            raise CodecError("missing or duplicate Template name")


def _decode_structure(source: pb.Payload.Metric, datatype: DataType) -> dict[str, Any]:
    if datatype == DataType.DATASET:
        table = source.dataset_value
        if (
            not table.types
            or len(table.types) != len(table.columns)
            or table.num_of_columns != len(table.types)
        ):
            raise CodecError("DataSet column count mismatch")
        types = [_basic(t) for t in table.types]
        rows: list[list[Any]] = []
        for row in table.rows:
            if len(row.elements) != len(types):
                raise CodecError("DataSet row width mismatch")
            rows.append(
                [
                    value_to_json(_decode_value(cell, kind, "DataSet cell"))
                    for cell, kind in zip(row.elements, types, strict=True)
                ]
            )
        return {"columns": list(table.columns), "types": [t.name for t in types], "rows": rows}
    t = source.template_value
    _check_template(t)
    result: dict[str, Any] = {"is_definition": t.is_definition}
    if t.HasField("version"):
        result["version"] = t.version
    if t.HasField("template_ref"):
        result["template_ref"] = t.template_ref
    params: list[dict[str, Any]] = []
    for param in t.parameters:
        kind = _basic(param.type)
        item: dict[str, Any] = {"name": param.name, "datatype": kind.name}
        if param.WhichOneof("value"):
            item["value"] = value_to_json(_decode_value(param, kind, "Template parameter"))
        params.append(item)
    if params:
        result["parameters"] = params
    result["metrics"] = payload_to_json(_decode_payload(pb.Payload(metrics=t.metrics), {}, False))[
        "metrics"
    ]
    return result


def _encode_value(target: _Field, datatype: DataType, value: Value) -> None:
    if datatype in _INT_RANGES:
        number = _check_int(datatype, value)
        if datatype in _INT32_FIELD:
            target.int_value = number & 0xFFFFFFFF
        else:
            target.long_value = number & 0xFFFFFFFFFFFFFFFF
    elif datatype in (DataType.FLOAT, DataType.DOUBLE):
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise CodecError(f"{datatype.name} needs a number")
        if datatype is DataType.FLOAT:
            target.float_value = float(value)
        else:
            target.double_value = float(value)
    elif datatype is DataType.BOOLEAN:
        if not isinstance(value, bool):
            raise CodecError("Boolean needs a bool")
        target.boolean_value = value
    elif datatype in _STRING_TYPES:
        if not isinstance(value, str):
            raise CodecError(f"{datatype.name} needs a str")
        target.string_value = value
    elif (
        datatype in (DataType.DATASET, DataType.TEMPLATE)
        and isinstance(target, pb.Payload.Metric)
        and isinstance(value, dict)
    ):
        _encode_structure(target, datatype, value)
    elif datatype in (DataType.BYTES, DataType.FILE) and isinstance(target, pb.Payload.Metric):
        if not isinstance(value, bytes):
            raise CodecError("Bytes needs bytes")
        target.bytes_value = value
    elif datatype in ARRAY_TYPES and isinstance(target, pb.Payload.Metric):
        target.bytes_value = _encode_array(datatype, value)
    else:
        raise CodecError(f"datatype {datatype.name} is not supported by spbcheck")


def _decode_value(source: _Field, datatype: DataType, where: str) -> Value:
    kind = source.WhichOneof("value")
    if kind is None or kind == "extension_value":
        raise CodecError(f"{where} has no value and is not null")
    if datatype in _INT_RANGES:
        # Accept both integer fields: Tahu C v1.0.21 puts UInt32 in long_value.
        if kind == "int_value":
            raw = source.int_value
        elif kind == "long_value":
            raw = source.long_value
        else:
            raise CodecError(f"{where}: {datatype.name} carries {kind}")
        if datatype in _BITS:
            return _signed(raw, _BITS[datatype])
        value = raw
        _check_int(datatype, value)
        return value
    expected = {
        DataType.FLOAT: "float_value",
        DataType.DOUBLE: "double_value",
        DataType.BOOLEAN: "boolean_value",
        DataType.BYTES: "bytes_value",
        DataType.FILE: "bytes_value",
        DataType.DATASET: "dataset_value",
        DataType.TEMPLATE: "template_value",
    }.get(datatype, "string_value" if datatype in _STRING_TYPES else None)
    if datatype in ARRAY_TYPES:
        expected = "bytes_value"
    if expected is None:
        raise CodecError(f"datatype {datatype.name} is not supported by spbcheck")
    if kind != expected:
        raise CodecError(f"{where}: {datatype.name} carries {kind}, expected {expected}")
    if isinstance(source, pb.Payload.Metric) and datatype in ARRAY_TYPES:
        return _decode_array(datatype, source.bytes_value)
    if isinstance(source, pb.Payload.Metric) and datatype in (DataType.DATASET, DataType.TEMPLATE):
        return _decode_structure(source, datatype)
    result: Value = getattr(source, kind)
    return result


def _encode_property(target: pb.Payload.PropertyValue, value: Any) -> None:
    if isinstance(value, Typed):
        target.type = value.datatype
        if value.value is None:
            if value.datatype not in PROPERTY_TYPES:
                raise CodecError(f"{value.datatype} is not a property type")
            target.is_null = True
        elif value.datatype in PROPERTY_SCALARS:
            _encode_value(target, DataType(value.datatype), value.value)
        else:
            raise CodecError(f"a typed property value is a basic type, not {value.datatype}")
    elif isinstance(value, dict):
        target.type = PROPERTY_SET
        _encode_set(target.propertyset_value, value)  # pyright: ignore[reportUnknownArgumentType]
    elif isinstance(value, list):
        target.type = PROPERTY_SET_LIST
        target.propertysets_value.SetInParent()
        for item in value:  # pyright: ignore[reportUnknownVariableType]
            if not isinstance(item, dict):
                raise CodecError(f"a PropertySetList holds PropertySets, not {item!r}")
            _encode_set(target.propertysets_value.propertyset.add(), item)  # pyright: ignore[reportUnknownArgumentType]
    elif type(value) in _PLAIN_PROPERTY:
        target.type = _PLAIN_PROPERTY[type(value)]
        _encode_value(target, _PLAIN_PROPERTY[type(value)], value)
    else:
        raise CodecError(f"unsupported property value {value!r}")


def _encode_set(target: pb.Payload.PropertySet, values: dict[str, Any]) -> None:
    target.SetInParent()
    for key, value in values.items():
        target.keys.append(key)
        _encode_property(target.values.add(), value)


def _decode_set(
    source: pb.Payload.PropertySet,
    where: str,
    path: str,
    wire: list[tuple[str, int | None, str | None]],
) -> dict[str, Any]:
    if len(source.keys) != len(source.values):
        raise CodecError(f"{where}: property keys and values differ in length")
    result: dict[str, Any] = {}
    for key, value in zip(source.keys, source.values, strict=True):
        if key in result:
            raise CodecError(f"{where}: property {key!r} appears twice")
        result[key] = _decode_property(value, f"{where} property {key!r}", f"{path}{key}", wire)
    return result


def _decode_property(
    source: pb.Payload.PropertyValue,
    where: str,
    path: str,
    wire: list[tuple[str, int | None, str | None]],
) -> Any:
    kind = source.WhichOneof("value")
    known = source.type if source.HasField("type") and source.type in PROPERTY_TYPES else None
    wire.append(
        (
            path,
            source.type if source.HasField("type") else None,
            "is_null" if source.is_null else kind,
        )
    )
    if source.is_null and kind is not None:
        raise CodecError(f"{where} is null but carries {kind}")
    if kind == "propertyset_value" and known in (None, PROPERTY_SET):
        return _decode_set(source.propertyset_value, where, f"{path}/", wire)
    if kind == "propertysets_value" and known in (None, PROPERTY_SET_LIST):
        return [
            _decode_set(item, where, f"{path}[{index}]/", wire)
            for index, item in enumerate(source.propertysets_value.propertyset)
        ]
    if known is None:
        # No type, or not a property type: the session reports it; keep what was sent.
        return (
            None if source.is_null or kind in (None, "extension_value") else getattr(source, kind)
        )
    if source.is_null:
        return Typed(known, None)
    if known not in PROPERTY_SCALARS:
        raise CodecError(f"{where}: {_PROPERTY_TYPE_NAMES[known]} carries {kind}")
    value = _decode_value(source, DataType(known), where)
    plain = _PLAIN_PROPERTY.get(type(value))  # pyright: ignore[reportArgumentType]
    return value if plain == known else Typed(DataType(known), value)


def encode(payload: Payload, *, strip_datatypes: bool = False) -> bytes:
    """Encode a payload.

    `strip_datatypes` leaves datatypes out of the wire form, as Sparkplug 3.0 asks for
    DATA and CMD messages (a SHOULD NOT: datatypes belong in births). The value is still
    checked against `Metric.datatype`.
    """
    return _encode_payload(payload, strip_datatypes).SerializeToString()


def _encode_payload(payload: Payload, strip_datatypes: bool) -> pb.Payload:
    message = pb.Payload()
    if payload.timestamp is not None:
        message.timestamp = payload.timestamp
    if payload.seq is not None:
        message.seq = payload.seq
    if payload.uuid is not None:
        message.uuid = payload.uuid
    if payload.body is not None:
        message.body = payload.body
    for metric in payload.metrics:
        target = message.metrics.add()
        if metric.name is not None:
            target.name = metric.name
        if metric.alias is not None:
            target.alias = metric.alias
        if metric.timestamp is not None:
            target.timestamp = metric.timestamp
        if metric.datatype is not None and not strip_datatypes:
            target.datatype = metric.datatype
        if metric.is_historical:
            target.is_historical = True
        if metric.is_transient:
            target.is_transient = True
        if metric.properties:
            _encode_set(target.properties, metric.properties)
        if metric.metadata:
            try:
                target.metadata.CopyFrom(pb.Payload.MetaData(**metric.metadata))
            except (TypeError, ValueError, OverflowError) as error:
                raise CodecError(f"invalid metadata: {error}") from error
        if metric.is_null or metric.value is None:
            target.is_null = True
        else:
            if metric.datatype is None:
                raise CodecError(f"metric {metric.name!r} has a value but no datatype")
            _encode_value(target, metric.datatype, metric.value)
    return message


def _check_limits(data: bytes, message: pb.Payload, limits: DecodeLimits) -> None:
    def text(value: str | bytes, what: str, limit: int) -> None:
        size = len(value.encode("utf-8") if isinstance(value, str) else value)
        if size > limit:
            raise CodecError(f"{what} is {size} bytes, limit {limit}")

    def property_set(source: pb.Payload.PropertySet, depth: int, where: str) -> None:
        if depth > limits.depth:
            raise CodecError(f"{where}: PropertySet depth {depth}, limit {limits.depth}")
        if len(source.keys) > limits.properties:
            raise CodecError(f"{where}: {len(source.keys)} properties, limit {limits.properties}")
        for key, value in zip(source.keys, source.values, strict=False):
            text(key, f"{where}: property key", limits.name_bytes)
            kind = value.WhichOneof("value")
            if kind == "string_value":
                text(value.string_value, f"{where}: property {key}", limits.value_bytes)
            elif kind == "propertyset_value":
                property_set(value.propertyset_value, depth + 1, f"{where}/{key}")
            elif kind == "propertysets_value":
                for item in value.propertysets_value.propertyset:
                    property_set(item, depth + 1, f"{where}/{key}")

    if len(data) > limits.frame:
        raise CodecError(f"payload is {len(data)} bytes, limit {limits.frame}")
    if len(message.metrics) > limits.metrics:
        raise CodecError(f"{len(message.metrics)} metrics, limit {limits.metrics}")
    text(message.uuid, "uuid", limits.value_bytes)
    text(message.body, "body", limits.value_bytes)
    count = 0

    def check_metric(index: int, metric: pb.Payload.Metric, depth: int) -> None:
        nonlocal count
        count += 1
        if count > limits.metrics or depth > limits.depth:
            raise CodecError("Template exceeds metric count or depth limit")
        where = metric.name or f"metric {index}"
        text(metric.name, f"{where}: name", limits.name_bytes)
        kind = metric.WhichOneof("value")
        if kind == "string_value":
            text(metric.string_value, f"{where}: value", limits.value_bytes)
        elif kind == "bytes_value":
            text(metric.bytes_value, f"{where}: value", limits.value_bytes)
        elif kind == "dataset_value":
            text(metric.dataset_value.SerializeToString(), where, limits.value_bytes)
            for col in metric.dataset_value.columns:
                text(col, where, limits.name_bytes)
        elif kind == "template_value":
            t = metric.template_value
            text(t.SerializeToString(), where, limits.value_bytes)
            text(t.template_ref, where, limits.name_bytes)
            for p in t.parameters:
                text(p.name, where, limits.name_bytes)
            for i, member in enumerate(t.metrics):
                check_metric(i, member, depth + 1)
        if metric.HasField("metadata"):
            text(metric.metadata.SerializeToString(), where, limits.value_bytes)
        if metric.HasField("properties"):
            property_set(metric.properties, depth + 1, where)

    for index, metric in enumerate(message.metrics):
        check_metric(index, metric, 0)


def decode(
    data: bytes,
    datatypes: dict[int | str, DataType] | None = None,
    limits: DecodeLimits | None = None,
    untyped: bool = False,
) -> Payload:
    """Decode a payload.

    Sparkplug requires datatypes only in births, so `datatypes` maps aliases (int) and
    names (str) to their birth types for every other message. With `limits`, a
    payload over any limit is rejected as a whole; the frame size is checked before
    parsing. `untyped` keeps a metric whose datatype is unknown,
    without its value, instead of rejecting the payload: for DATA that arrives before
    its birth, whose seq and timestamps a Host still reads.
    """
    if limits is not None and len(data) > limits.frame:
        raise CodecError(f"payload is {len(data)} bytes, limit {limits.frame}")
    message = pb.Payload()
    try:
        message.ParseFromString(data)
    except DecodeError as error:
        raise CodecError(f"not a Sparkplug B payload: {error}") from error
    if limits is not None:
        _check_limits(data, message, limits)
    return _decode_payload(message, datatypes or {}, untyped)


def _decode_payload(
    message: pb.Payload, datatypes: dict[int | str, DataType], untyped: bool
) -> Payload:
    payload = Payload(
        timestamp=message.timestamp if message.HasField("timestamp") else None,
        seq=message.seq if message.HasField("seq") else None,
        uuid=message.uuid if message.HasField("uuid") else None,
        body=message.body if message.HasField("body") else None,
    )
    known = datatypes or {}
    for source in message.metrics:
        alias = source.alias if source.HasField("alias") else None
        if source.HasField("datatype"):
            if source.datatype not in DataType._value2member_map_:
                raise CodecError(f"unknown datatype {source.datatype}")
            datatype: DataType | None = DataType(source.datatype)
        else:
            datatype = known.get(alias) if alias is not None else None
            if datatype is None and source.HasField("name"):
                datatype = known.get(source.name)
        label = f"metric {source.name or alias!r}"
        wire: list[tuple[str, int | None, str | None]] = []
        properties = _decode_set(source.properties, label, "", wire)
        metric = Metric(
            name=source.name if source.HasField("name") else None,
            alias=alias,
            datatype=datatype,
            timestamp=source.timestamp if source.HasField("timestamp") else None,
            is_null=source.is_null,
            is_historical=source.is_historical,
            is_transient=source.is_transient,
            properties=properties,
            metadata={f.name: v for f, v in source.metadata.ListFields()},
            datatype_on_wire=source.HasField("datatype"),
            property_wire=wire,
        )
        if source.is_null and source.WhichOneof("value") is not None:
            raise CodecError(f"metric {metric.name or alias!r} is null but carries a value")
        if not source.is_null:
            if datatype is None:
                if not untyped:
                    raise CodecError(f"metric {metric.name or alias!r} has no known datatype")
            else:
                metric.value = _decode_value(source, datatype, label)
        payload.metrics.append(metric)
    return payload


def value_to_json(value: Value) -> Any:
    """JSON form used by golden files and recordings; an array is a list of these forms."""
    if isinstance(value, list):
        return [value_to_json(item) for item in value]
    if isinstance(value, bytes):
        return {"base64": base64.b64encode(value).decode()}
    if isinstance(value, float) and not math.isfinite(value):
        return {"float": "nan" if math.isnan(value) else ("inf" if value > 0 else "-inf")}
    return value


def value_from_json(value: Any) -> Value:
    if isinstance(value, list):
        items: list[Any] = [value_from_json(item) for item in value]  # pyright: ignore[reportUnknownVariableType]
        if any(isinstance(item, list | bytes | dict) or item is None for item in items):
            raise CodecError(f"an array holds only numbers, bools and strings: {value!r}")
        return items
    if isinstance(value, dict):
        form: dict[str, object] = value  # type: ignore[assignment]
        if "columns" in form or "is_definition" in form:
            return form
        if "base64" in form:
            return base64.b64decode(str(form["base64"]))
        if "float" in form:
            return float(str(form["float"]))
        raise CodecError(f"unknown JSON value form {value!r}")
    if value is None or isinstance(value, int | float | str):
        return value
    raise CodecError(f"unsupported JSON value {value!r}")


def property_to_json(value: Any) -> Any:
    """JSON form of a property value: plain for Boolean, Int64, Double and String;
    `{"type": "INT32", "value": 192}` for other types and typed nulls; `{"set": {...}}` for
    a PropertySet and `{"sets": [{...}]}` for a PropertySetList."""
    if isinstance(value, Typed):
        return {
            "type": _PROPERTY_TYPE_NAMES.get(value.datatype, value.datatype),
            "value": value_to_json(value.value),
        }
    if isinstance(value, dict):
        return {"set": {k: property_to_json(v) for k, v in value.items()}}  # pyright: ignore[reportUnknownVariableType]
    if isinstance(value, list):
        return {"sets": [property_to_json(item)["set"] for item in value]}  # pyright: ignore[reportUnknownVariableType]
    return value_to_json(value)


def property_from_json(value: Any) -> Any:
    form: dict[str, Any] = value if isinstance(value, dict) else {}  # pyright: ignore[reportUnknownVariableType]
    if form.keys() == {"set"} and isinstance(form["set"], dict):
        items: dict[str, Any] = form["set"]  # pyright: ignore[reportUnknownVariableType]
        return {k: property_from_json(v) for k, v in items.items()}
    if form.keys() == {"sets"} and isinstance(form["sets"], list):
        sets: list[Any] = form["sets"]  # pyright: ignore[reportUnknownVariableType]
        if not all(isinstance(item, dict) for item in sets):
            raise CodecError(f"a PropertySetList holds PropertySets: {value!r}")
        return [property_from_json({"set": item}) for item in sets]
    if form.keys() == {"type", "value"}:
        names = {name: number for number, name in _PROPERTY_TYPE_NAMES.items()}
        if form["type"] not in names:
            raise CodecError(f"unknown property type {form['type']!r}")
        return Typed(names[form["type"]], value_from_json(form["value"]))
    if isinstance(value, list):
        raise CodecError(f"a property value is not a list: {value!r}")
    return value_from_json(value)


def payload_to_json(payload: Payload) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key in ("timestamp", "seq", "uuid"):
        if getattr(payload, key) is not None:
            result[key] = getattr(payload, key)
    if payload.body is not None:
        result["body"] = value_to_json(payload.body)
    metrics: list[dict[str, Any]] = []
    for metric in payload.metrics:
        item: dict[str, Any] = {}
        if metric.name is not None:
            item["name"] = metric.name
        if metric.alias is not None:
            item["alias"] = metric.alias
        if metric.datatype is not None:
            item["datatype"] = metric.datatype.name
        if metric.timestamp is not None:
            item["timestamp"] = metric.timestamp
        if metric.is_null:
            item["is_null"] = True
        else:
            item["value"] = value_to_json(metric.value)
        if metric.metadata:
            item["metadata"] = metric.metadata
        for flag in ("is_historical", "is_transient"):
            if getattr(metric, flag):
                item[flag] = True
        if metric.properties:
            item["properties"] = {k: property_to_json(v) for k, v in metric.properties.items()}
        metrics.append(item)
    result["metrics"] = metrics
    return result


def payload_from_json(data: dict[str, Any]) -> Payload:
    body = data.get("body")
    payload = Payload(
        timestamp=data.get("timestamp"),
        seq=data.get("seq"),
        uuid=data.get("uuid"),
        body=value_from_json(body) if body is not None else None,  # type: ignore[arg-type]
    )
    for item in data.get("metrics", []):
        datatype = DataType[item["datatype"]] if "datatype" in item else None
        payload.metrics.append(
            Metric(
                name=item.get("name"),
                alias=item.get("alias"),
                datatype=datatype,
                value=value_from_json(item.get("value")),
                timestamp=item.get("timestamp"),
                is_null=bool(item.get("is_null", False)),
                is_historical=bool(item.get("is_historical", False)),
                is_transient=bool(item.get("is_transient", False)),
                properties={
                    k: property_from_json(v) for k, v in item.get("properties", {}).items()
                },
                metadata=item.get("metadata", {}),
            )
        )
    return payload
