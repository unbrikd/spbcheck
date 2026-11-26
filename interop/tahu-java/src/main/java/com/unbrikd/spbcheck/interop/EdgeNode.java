package com.unbrikd.spbcheck.interop;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.tahu.edge.EdgeClient;
import org.eclipse.tahu.edge.api.MetricHandler;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.EdgeNodeDescriptor;
import org.eclipse.tahu.message.model.MessageType;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.eclipse.tahu.message.model.SparkplugBPayloadMap;
import org.eclipse.tahu.message.model.SparkplugBPayloadMap.SparkplugBPayloadMapBuilder;
import org.eclipse.tahu.message.model.SparkplugDescriptor;
import org.eclipse.tahu.message.model.SparkplugMeta;
import org.eclipse.tahu.message.model.StatePayload;
import org.eclipse.tahu.message.model.Topic;
import org.eclipse.tahu.model.MqttServerDefinition;
import org.eclipse.tahu.mqtt.ClientCallback;
import org.eclipse.tahu.mqtt.MqttClientId;
import org.eclipse.tahu.mqtt.MqttServerName;
import org.eclipse.tahu.mqtt.MqttServerUrl;
import org.eclipse.tahu.util.TopicUtil;
import org.eclipse.paho.client.mqttv3.MqttMessage;

/**
 * A Tahu {@link EdgeClient} Edge Node with deterministic scalar metrics.
 *
 * <p>
 * It follows the Tahu TCK-compatible implementation (compat_impl/edge SparkplugEdgeNode, v1.0.21): bdSeq handling,
 * NCMD rebirth and LWT recovery are the same; the random simulator is replaced by fixed metrics so spbcheck can check
 * values. bdSeq starts at 0 for each process (no file persistence) to keep runs independent.
 */
final class EdgeNode implements MetricHandler, ClientCallback {

	private static final ObjectMapper JSON = new ObjectMapper();

	private final Config config;
	private final EdgeNodeDescriptor node;
	private final Topic deathTopic;
	private final Object lock = new Object();
	private final AtomicLong tick = new AtomicLong();
	private final CountDownLatch connected = new CountDownLatch(1);
	private long birthBdSeq;
	private long deathBdSeq;
	private EdgeClient client;

	private EdgeNode(Config config) {
		this.config = config;
		this.node = new EdgeNodeDescriptor(config.group(), config.node());
		this.deathTopic = new Topic(SparkplugMeta.SPARKPLUG_B_TOPIC_PREFIX, config.group(), config.node(),
				MessageType.NDEATH);
	}

	static void run(Config config) throws Exception {
		EdgeNode edge = new EdgeNode(config);
		List<MqttServerDefinition> servers = new ArrayList<>();
		servers.add(new MqttServerDefinition(new MqttServerName("spbcheck"),
				// The group makes the client id unique per test, so a node still stopping can't take over this one's
				// connection on a shared broker.
				new MqttClientId("tahu-edge-" + config.group() + "-" + config.node(), false),
				new MqttServerUrl(config.url()),
				config.username(), config.password(), 30, edge.deathTopic));
		edge.client = new EdgeClient(edge, edge.node, config.devices(), config.primaryHost(), config.aliases(), 1000L,
				servers, edge, null);
		Thread clientThread = new Thread(edge.client, "tahu-edge");
		clientThread.start();
		System.err.println("tahu edge node " + edge.node + " running for " + config.runSeconds() + " s");

		// The run time counts from the first connection, so a slow container start doesn't shorten the session.
		edge.connected.await();
		long end = System.currentTimeMillis() + config.runSeconds() * 1000;
		while (System.currentTimeMillis() < end) {
			Thread.sleep(config.periodMs());
			edge.publishData();
		}
		// Clean shutdown: Tahu publishes DDEATHs and disconnects without the Will.
		edge.client.shutdown();
		clientThread.join(5000);
		System.exit(0);
	}

	private void publishData() {
		if (client == null || !client.isConnectedToPrimaryHost()) {
			return; // Tahu also drops DATA before BIRTH; mirror compat_impl's periodic publisher.
		}
		long n = tick.incrementAndGet();
		try {
			client.publishNodeData(new SparkplugBPayloadBuilder().setTimestamp(new Date())
					.addMetric(metric("Counter", MetricDataType.UInt32, n)).createPayload());
			for (String device : config.devices()) {
				client.publishDeviceData(device, new SparkplugBPayloadBuilder().setTimestamp(new Date())
						.addMetric(metric("Temperature", MetricDataType.Float, 20.0f + n % 10))
						.addMetric(metric("Level", MetricDataType.Int16, (short) -n)).createPayload());
			}
		} catch (Exception e) {
			System.err.println("publish failed: " + e);
		}
	}

	private static Metric metric(String name, MetricDataType type, Object value) throws Exception {
		return metric(name, type, value, new Date());
	}

	/**
	 * A birth is one snapshot, so all its metrics share one timestamp. Tahu's SparkplugBPayloadMap does not keep the
	 * insertion order, so differing timestamps can end up out of chronological order (docs/tahu.md F6).
	 */
	private static Metric metric(String name, MetricDataType type, Object value, Date timestamp) throws Exception {
		return new MetricBuilder(name, type, value).timestamp(timestamp).createMetric();
	}

	// MetricHandler API ------------------------------------------------------------------------

	@Override
	public Topic getDeathTopic() {
		return deathTopic;
	}

	@Override
	public byte[] getDeathPayloadBytes() throws Exception {
		synchronized (lock) {
			if (deathBdSeq == 256) {
				deathBdSeq = 0;
			}
			SparkplugBPayload payload = new SparkplugBPayloadBuilder().setTimestamp(new Date())
					.addMetric(new MetricBuilder("bdSeq", MetricDataType.Int64, deathBdSeq).createMetric())
					.createPayload();
			birthBdSeq = deathBdSeq;
			deathBdSeq++;
			return new SparkplugBPayloadEncoder().getBytes(payload, true);
		}
	}

	@Override
	public void publishBirthSequence() {
		try {
			Date now = new Date();
			SparkplugBPayloadMap nbirth = new SparkplugBPayloadMapBuilder().setTimestamp(now)
					.addMetric(new MetricBuilder("bdSeq", MetricDataType.Int64, birthBdSeq).timestamp(now)
							.createMetric())
					.addMetric(metric("Counter", MetricDataType.UInt32, tick.get(), now))
					.addMetric(metric("Version", MetricDataType.String, "tahu-1.0.21", now))
					.addMetric(metric("Serial", MetricDataType.UInt64, new BigInteger("18446744073709551615"), now))
					.createPayload();
			client.publishNodeBirth(nbirth);
			for (String device : config.devices()) {
				client.publishDeviceBirth(device, new SparkplugBPayloadBuilder().setTimestamp(now)
						.addMetric(metric("Temperature", MetricDataType.Float, 20.0f, now))
						.addMetric(metric("Level", MetricDataType.Int16, (short) 0, now))
						.addMetric(metric("Enabled", MetricDataType.Boolean, true, now)).createPayload());
			}
		} catch (Exception e) {
			System.err.println("birth failed: " + e);
		}
	}

	@Override
	public boolean hasMetric(SparkplugDescriptor descriptor, String metricName) {
		return true;
	}

	// ClientCallback API -----------------------------------------------------------------------

	@Override
	public void shutdown() {
	}

	@Override
	public void messageArrived(MqttServerName server, MqttServerUrl url, MqttClientId clientId, String rawTopic,
			MqttMessage message) {
		try {
			Topic topic = TopicUtil.parseTopic(rawTopic);
			if (rawTopic.startsWith(SparkplugMeta.SPARKPLUG_TOPIC_HOST_STATE_PREFIX + "/")) {
				StatePayload state = JSON.readValue(message.getPayload(), StatePayload.class);
				client.handleStateMessage(topic.getHostApplicationId(), state);
				return;
			}
			if (topic.isType(MessageType.NDEATH) && !client.isDisconnectedOrDisconnecting()
					&& client.isConnectedToPrimaryHost()) {
				// Unexpected LWT for our own session: rebirth (same as compat_impl).
				SparkplugBPayload death = new SparkplugBPayloadDecoder().buildFromByteArray(message.getPayload(), null);
				Metric bdSeq = death.getMetrics().stream().filter(m -> "bdSeq".equals(m.getName())).findFirst()
						.orElse(null);
				if (bdSeq != null && ((Long) bdSeq.getValue()) == birthBdSeq) {
					client.handleRebirthRequest(true);
				}
				return;
			}
			if (topic.isType(MessageType.NCMD)) {
				SparkplugBPayload payload = new SparkplugBPayloadDecoder().buildFromByteArray(message.getPayload(), null);
				for (Metric metric : payload.getMetrics()) {
					if (SparkplugMeta.METRIC_NODE_REBIRTH.equals(metric.getName())
							&& Boolean.TRUE.equals(metric.getValue())) {
						System.err.println("rebirth requested");
						client.handleRebirthRequest(true);
					}
				}
			}
		} catch (Exception e) {
			System.err.println("failed to handle " + rawTopic + ": " + e);
		}
	}

	@Override
	public void connectionLost(MqttServerName server, MqttServerUrl url, MqttClientId clientId, Throwable cause) {
		System.err.println("connection lost: " + cause);
	}

	@Override
	public void connectComplete(boolean reconnect, MqttServerName server, MqttServerUrl url, MqttClientId clientId) {
		// Tests wait for this line before they time the node.
		Host.event("connect", null);
		connected.countDown();
	}
}
