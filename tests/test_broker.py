"""Host and node simulator talking through a real Mosquitto broker."""

from __future__ import annotations

import io
import json
import threading
import time
import uuid
from pathlib import Path

import pytest
from conftest import RestartableBroker, streaming_meter

from spbcheck.host import Host
from spbcheck.mqtt import Broker, BrokerError, Connection
from spbcheck.node_sim import NodeSimulator
from spbcheck.scenario import Scenario, load_scenario
from spbcheck.session import Observation
from spbcheck.topic import MessageType

pytestmark = pytest.mark.broker
SCENARIOS = Path(__file__).parents[1] / "scenarios"


def unique(scenario: Scenario, **changes: object) -> Scenario:
    """Give each test its own group so retained STATE and sessions never mix."""
    return scenario.model_copy(update={"group": f"t-{uuid.uuid4().hex[:8]}", **changes})


def kind(message_type: MessageType, device: str | None = None):
    def match(item: Observation) -> bool:
        return (
            item.topic is not None
            and item.topic.message_type is message_type
            and (device is None or item.topic.device == device)
        )

    return match


def errors(host: Host) -> list[str]:
    return [
        f"{item.message.topic}: {v.code}"
        for item in host.observations
        for v in item.violations
        if v.severity.value == "error"
    ]


def test_meter_scenario_is_clean_and_ends_with_will(broker: Broker) -> None:
    scenario = unique(load_scenario(SCENARIOS / "meter.yaml"))
    sink = io.StringIO()
    host = Host(broker, host_id=f"h-{scenario.group}", groups=(scenario.group,), sink=sink)
    host.start()
    try:
        NodeSimulator(broker, scenario).run()
        host.wait_for(kind(MessageType.NDEATH))
        assert errors(host) == []
        assert not host.tracker.node(scenario.group, scenario.node).online
        types = [item.topic.message_type for item in host.observations if item.topic]
        assert types.count(MessageType.DBIRTH) == 2
        assert types.count(MessageType.DDATA) == 3
        records = [json.loads(line) for line in sink.getvalue().splitlines()]
        assert len(records) == len(host.observations)
    finally:
        host.stop()


def test_host_requests_rebirth_after_seq_gap(broker: Broker) -> None:
    scenario = unique(load_scenario(SCENARIOS / "faults-seq-gap.yaml"))
    host = Host(broker, host_id=f"h-{scenario.group}", groups=(scenario.group,))
    host.start()
    simulator = NodeSimulator(broker, scenario)
    try:
        simulator.run()
        gap = host.wait_for(lambda item: any(v.code == "seq-gap" for v in item.violations))
        assert gap.request_rebirth == (scenario.group, scenario.node)
        node = host.tracker.node(scenario.group, scenario.node)
        host.wait_for(lambda item: kind(MessageType.DBIRTH)(item) and node.births == 2)
        assert node.online
        assert any(t.message_type is MessageType.NCMD for t, _ in simulator.commands)
    finally:
        simulator.disconnect()
        host.stop()


def test_reconnect_increments_bdseq_and_clean_stop_sends_ndeath(broker: Broker) -> None:
    scenario = unique(
        Scenario.model_validate({"group": "g", "node": "n", "steps": [{"action": "reconnect"}]})
    )
    host = Host(broker, groups=(scenario.group,))
    host.start()
    simulator = NodeSimulator(broker, scenario)
    try:
        simulator.run()
        host.wait_for(
            lambda item: (
                kind(MessageType.NBIRTH)(item) and host.tracker.node(scenario.group, "n").bdseq == 1
            )
        )
        simulator.disconnect()
        death = host.wait_for(kind(MessageType.NDEATH))
        assert death.payload is not None
        assert [m.value for m in death.payload.metrics if m.name == "bdSeq"] in ([0], [1])
        host.wait_for(lambda _item: not host.tracker.node(scenario.group, "n").online)
        assert errors(host) == []
    finally:
        host.stop()


def test_primary_host_state_and_node_waits_for_it(broker: Broker) -> None:
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    scenario = unique(Scenario.model_validate({"group": "g", "node": "n"}), primary_host_id=host_id)
    sniffer = Host(broker, groups=(scenario.group,))
    sniffer.start()
    host = Host(broker, host_id=host_id, groups=(scenario.group,))
    host.start()
    simulator = NodeSimulator(broker, scenario)
    try:
        state_topic = f"spBv1.0/STATE/{host_id}"

        def mine(item: Observation) -> bool:
            return item.message.topic == state_topic and item.state is not None

        online = sniffer.wait_for(
            lambda item: mine(item) and item.state is not None and item.state["online"]
        )
        late = Host(broker, groups=("none",))
        late.start()
        try:
            retained = late.wait_for(mine)
            assert retained.message.retain
            assert retained.message.qos == 1
        finally:
            late.stop()
        simulator.connect()
        sniffer.wait_for(kind(MessageType.NBIRTH))
        host.stop(crash=True)
        offline = sniffer.wait_for(
            lambda item: mine(item) and item.state is not None and not item.state["online"]
        )
        assert offline.state is not None
        assert online.state is not None
        assert offline.state["timestamp"] == online.state["timestamp"]
        assert errors(sniffer) == []
    finally:
        simulator.disconnect()
        sniffer.stop()
        # Clear the retained STATE this test left behind.
        cleaner = Connection(broker)
        cleaner.connect()
        cleaner.publish(f"spBv1.0/STATE/{host_id}", b"", qos=1, retain=True)
        cleaner.close()


def test_unreachable_broker_fails_fast() -> None:
    with pytest.raises(BrokerError):
        Connection(Broker("mqtt://127.0.0.1:1"), timeout=2).connect()


def test_sniffer_sees_publisher_retain_flags_with_mqtt5(broker: Broker) -> None:
    """MQTT 5 retain-as-published makes the retain rules checkable on live traffic."""
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    group = f"t-{uuid.uuid4().hex[:8]}"
    sniffer = Host(broker, groups=(group,))
    sniffer.start()
    publisher = Connection(broker)
    publisher.connect()
    state_topic = f"spBv1.0/STATE/{host_id}"
    try:
        body = json.dumps({"online": True, "timestamp": 1}).encode()
        publisher.publish(state_topic, body, qos=1, retain=False)
        state = sniffer.wait_for(lambda item: item.message.topic == state_topic)
        assert [v.code for v in state.violations] == ["state-not-retained"]
        publisher.publish(f"spBv1.0/{group}/NDATA/n", b"", qos=0, retain=True)
        data = sniffer.wait_for(lambda item: item.message.topic.endswith("/NDATA/n"))
        assert data.message.retain
    finally:
        publisher.publish(state_topic, b"", qos=1, retain=True)
        publisher.publish(f"spBv1.0/{group}/NDATA/n", b"", qos=0, retain=True)
        publisher.close()
        sniffer.stop()


def test_host_sniffer_and_node_sim_survive_a_broker_restart(
    restartable_broker: RestartableBroker,
) -> None:
    broker = restartable_broker.broker
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    scenario = streaming_meter(f"t-{uuid.uuid4().hex[:8]}", 60, host_id)
    sniffer = Host(broker, groups=(scenario.group,))
    sniffer.start()
    host = Host(broker, host_id=host_id, groups=(scenario.group,))
    host.start()
    simulator = NodeSimulator(broker, scenario)
    runner = threading.Thread(target=simulator.run, daemon=True)
    try:
        runner.start()
        for observer in (host, sniffer):
            observer.wait_for(kind(MessageType.DDATA, "d1"))
        first_state = host.connect_ms
        restartable_broker.restart()
        node = host.tracker.node(scenario.group, scenario.node)
        # Every client reconnects by itself: the Host with a new STATE, the node with the
        # next bdSeq and new births, which both observers see as a clean new session. An
        # observer back after the node's NBIRTH asks for a rebirth on its first DATA.
        for observer in (host, sniffer):
            tracked = observer.tracker.node(scenario.group, scenario.node)
            observer.wait_for(
                lambda item, tracked=tracked: (
                    kind(MessageType.DDATA, "d1")(item) and tracked.online and tracked.bdseq == 1
                ),
                timeout=30,
            )
            assert errors(observer) == [], observer
        assert host.connect_ms > first_state
        states = [
            item.state
            for item in sniffer.observations
            if item.state is not None and item.message.topic == f"spBv1.0/STATE/{host_id}"
        ]
        assert states[-1] == {"online": True, "timestamp": host.connect_ms}
        assert node.online
    finally:
        simulator.disconnect()
        runner.join(timeout=30)
        host.stop()
        sniffer.stop()


def test_a_node_that_died_comes_back_with_the_next_bdseq(broker: Broker) -> None:
    scenario = unique(
        Scenario.model_validate(
            {
                "group": "g",
                "node": "n",
                "devices": [
                    {
                        "id": "d1",
                        "metrics": [{"name": "Voltage", "datatype": "Float", "value": 1.0}],
                    }
                ],
                "steps": [
                    {"action": "die"},
                    {"action": "data", "device": "d1", "values": {"Voltage": 2.0}},
                    {"action": "connect"},
                    {"action": "data", "device": "d1", "values": {"Voltage": 3.0}},
                ],
            }
        )
    )
    host = Host(broker, groups=(scenario.group,))
    host.start()
    simulator = NodeSimulator(broker, scenario)
    try:
        simulator.run()
        node = host.tracker.node(scenario.group, scenario.node)
        host.wait_for(lambda item: kind(MessageType.DDATA, "d1")(item) and node.bdseq == 1)
        deaths = [item for item in host.observations if kind(MessageType.NDEATH)(item)]
        assert len(deaths) == 1
        data = [item for item in host.observations if kind(MessageType.DDATA, "d1")(item)]
        assert len(data) == 1, "the DDATA due while dead was dropped"
        assert errors(host) == []
    finally:
        simulator.disconnect()
        host.stop()


def test_a_node_waiting_for_its_primary_host_sends_no_data(broker: Broker) -> None:
    """While it walks (its Primary Host went offline), the node's data steps are dropped,
    never published before its NBIRTH."""
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    scenario = streaming_meter(f"t-{uuid.uuid4().hex[:8]}", 24, host_id)
    sniffer = Host(broker, groups=(scenario.group,))
    sniffer.start()
    host = Host(broker, host_id=host_id, groups=(scenario.group,))
    host.start()
    simulator = NodeSimulator(broker, scenario)
    runner = threading.Thread(target=simulator.run, daemon=True)
    try:
        runner.start()
        sniffer.wait_for(kind(MessageType.DDATA, "d1"))
        host.stop()  # offline STATE: the node ends its session and waits
        sniffer.wait_for(kind(MessageType.NDEATH))
        time.sleep(1.5)  # data steps fall due while it waits
        host = Host(broker, host_id=host_id, groups=(scenario.group,))
        host.start()
        node = sniffer.tracker.node(scenario.group, scenario.node)
        sniffer.wait_for(lambda item: kind(MessageType.DDATA, "d1")(item) and node.bdseq == 1)
        assert errors(sniffer) == []
    finally:
        simulator.disconnect()
        runner.join(timeout=30)
        host.stop()
        sniffer.stop()
        cleaner = Connection(broker)
        cleaner.connect()
        cleaner.publish(f"spBv1.0/STATE/{host_id}", b"", qos=1, retain=True)
        cleaner.close()


def test_a_node_applies_a_host_write_and_answers_with_its_data(broker: Broker) -> None:
    """The Host's DCMD (by alias, no datatype) reaches the node, which applies it and
    reports the new value; the answer is what wait_for_result returns."""
    scenario = unique(
        Scenario.model_validate(
            {
                "group": "g",
                "node": "n",
                "devices": [
                    {
                        "id": "d1",
                        "metrics": [
                            {"name": "Setpoint", "datatype": "Int32", "value": 1, "writable": True},
                            {"name": "Reading", "datatype": "Float", "value": 2.0},
                        ],
                    }
                ],
            }
        )
    )
    host = Host(broker, groups=(scenario.group,))
    host.start()
    simulator = NodeSimulator(broker, scenario)
    try:
        simulator.connect()
        host.wait_for(kind(MessageType.DBIRTH, "d1"))
        command = host.write(scenario.group, "n", {"Setpoint": 42}, "d1")
        [answer] = host.wait_for_result(command)
        assert answer.payload is not None
        assert [m.value for m in answer.payload.metrics] == [42]
        assert simulator.values[("d1", "Setpoint")] == 42
        assert errors(host) == []
    finally:
        simulator.disconnect()
        host.stop()
