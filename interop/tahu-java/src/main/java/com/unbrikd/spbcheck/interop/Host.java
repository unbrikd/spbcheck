package com.unbrikd.spbcheck.interop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import org.eclipse.tahu.host.HostApplication;
import org.eclipse.tahu.host.api.MultiHostApplicationEventHandler;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.model.DeviceDescriptor;
import org.eclipse.tahu.message.model.EdgeNodeDescriptor;
import org.eclipse.tahu.message.model.Message;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.SparkplugDescriptor;
import org.eclipse.tahu.message.model.SparkplugMeta;
import org.eclipse.tahu.model.MqttServerDefinition;
import org.eclipse.tahu.mqtt.MqttClientId;
import org.eclipse.tahu.mqtt.MqttServerName;
import org.eclipse.tahu.mqtt.MqttServerUrl;
import org.eclipse.tahu.util.TopicUtil;

/**
 * A Tahu {@link HostApplication} (Primary Host) that prints every event as one JSON line on stdout.
 *
 * <p>
 * Same construction as the Tahu TCK-compatible host (compat_impl/host SparkplugHostApplication, v1.0.21). Tahu
 * reports protocol problems by sending a Node Control/Rebirth NCMD (and logging), so tests compare those events
 * with spbcheck's verdicts.
 */
final class Host implements MultiHostApplicationEventHandler {

	private static final ObjectMapper JSON = new ObjectMapper();
	private static final CountDownLatch CONNECTED = new CountDownLatch(1);

	static void run(Config config) throws Exception {
		List<MqttServerDefinition> servers = new ArrayList<>();
		servers.add(new MqttServerDefinition(new MqttServerName("spbcheck"),
				new MqttClientId("tahu-host-" + config.hostId(), false), new MqttServerUrl(config.url()),
				config.username(), config.password(), 30, null));
		HostApplication host = new HostApplication(new Host(), config.hostId(),
				new ArrayList<>(List.of(SparkplugMeta.SPARKPLUG_B_TOPIC_PREFIX + "/" + config.group() + "/#")),
				servers, null, new SparkplugBPayloadDecoder(), true);
		host.start(true);
		// start() connects asynchronously. Wait for the connection, so a slow container start doesn't count, then
		// give it time to subscribe and publish its online STATE.
		CONNECTED.await();
		Thread.sleep(1500);
		print(emit("started", null).put("host_id", config.hostId()));
		if (config.writes() != null) {
			write(host, config.writes());
		}
		Thread.sleep(config.runSeconds() * 1000);
		host.shutdown();
		event("stopped", null);
		System.exit(0);
	}

	/**
	 * Sends each {"after_ms", "topic", "payload"} write through Tahu's own command API, which strips the
	 * datatypes and publishes at QoS 0, not retained. The payload is in spbcheck's golden JSON form.
	 */
	private static void write(HostApplication host, String writes) throws Exception {
		for (JsonNode write : JSON.readTree(writes)) {
			Thread.sleep(write.path("after_ms").asLong(0));
			String topic = write.get("topic").asText();
			host.publishCommand(TopicUtil.parseTopic(topic), Golden.fromJson(write.get("payload")));
			print(emit("command", null).put("topic", topic));
		}
	}

	private static synchronized ObjectNode emit(String event, SparkplugDescriptor descriptor) {
		ObjectNode line = JSON.createObjectNode().put("event", event).put("time", System.currentTimeMillis());
		if (descriptor != null) {
			line.put("descriptor", descriptor.getDescriptorString());
		}
		return line;
	}

	private static synchronized void print(ObjectNode line) {
		try {
			System.out.println(JSON.writeValueAsString(line));
			System.out.flush();
		} catch (Exception e) {
			System.err.println("cannot print event: " + e);
		}
	}

	/** Prints one JSON event line on stdout; the Edge Node uses it too. */
	static void event(String event, SparkplugDescriptor descriptor) {
		print(emit(event, descriptor));
	}

	private static void message(String event, SparkplugDescriptor descriptor, Message message) {
		ObjectNode line = emit(event, descriptor);
		if (message != null && message.getPayload() != null) {
			line.set("payload", Golden.toJson(message.getPayload()));
		}
		print(line);
	}

	private static void metric(String event, SparkplugDescriptor descriptor, Metric metric) {
		ObjectNode line = emit(event, descriptor).put("metric", metric.getName());
		print(line);
	}

	@Override
	public void onConnect(MqttServerName serverName) {
		event("connect", null);
		CONNECTED.countDown();
	}

	@Override
	public void onDisconnect(MqttServerName serverName) {
		event("disconnect", null);
	}

	@Override
	public void onMessage(MqttServerName serverName, SparkplugDescriptor descriptor, Message message) {
	}

	@Override
	public void onNodeBirthArrived(MqttServerName serverName, EdgeNodeDescriptor node, Message message) {
		message("nbirth", node, message);
	}

	@Override
	public void onNodeBirthComplete(MqttServerName serverName, EdgeNodeDescriptor node) {
	}

	@Override
	public void onNodeDataArrived(MqttServerName serverName, EdgeNodeDescriptor node, Message message) {
		message("ndata", node, message);
	}

	@Override
	public void onNodeDataComplete(MqttServerName serverName, EdgeNodeDescriptor node) {
	}

	@Override
	public void onNodeDeath(MqttServerName serverName, EdgeNodeDescriptor node, Message message) {
		message("ndeath", node, message);
	}

	@Override
	public void onNodeDeathComplete(MqttServerName serverName, EdgeNodeDescriptor node) {
	}

	@Override
	public void onDeviceBirthArrived(MqttServerName serverName, DeviceDescriptor device, Message message) {
		message("dbirth", device, message);
	}

	@Override
	public void onDeviceBirthComplete(MqttServerName serverName, DeviceDescriptor device) {
	}

	@Override
	public void onDeviceDataArrived(MqttServerName serverName, DeviceDescriptor device, Message message) {
		message("ddata", device, message);
	}

	@Override
	public void onDeviceDataComplete(MqttServerName serverName, DeviceDescriptor device) {
	}

	@Override
	public void onDeviceDeath(MqttServerName serverName, DeviceDescriptor device, Message message) {
		message("ddeath", device, message);
	}

	@Override
	public void onDeviceDeathComplete(MqttServerName serverName, DeviceDescriptor device) {
	}

	@Override
	public void onBirthMetric(MqttServerName serverName, SparkplugDescriptor descriptor, Metric metric) {
	}

	@Override
	public void onDataMetric(MqttServerName serverName, SparkplugDescriptor descriptor, Metric metric) {
	}

	@Override
	public void onStale(MqttServerName serverName, SparkplugDescriptor descriptor, Metric metric) {
		metric("stale", descriptor, metric);
	}
}
