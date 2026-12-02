"""The node simulator's answers to writes: what it applies, what it ignores, and the DATA."""

from __future__ import annotations

import json
import threading
from typing import Any

import pytest

from spbcheck import node_sim as node_sim_module
from spbcheck.codec import DataType, Metric, Payload, Typed, Value, decode, encode
from spbcheck.mqtt import Broker
from spbcheck.node_sim import NodeSimulator, Write
from spbcheck.proto import sparkplug_b_pb2 as pb
from spbcheck.record import _Wire as Wire
from spbcheck.scenario import Scenario
from spbcheck.session import Message
from spbcheck.topic import MessageType, Topic

T = 1_700_000_000_000
ID = {"requestId": "write-1"}
NCMD = "spBv1.0/g/NCMD/n"
DCMD = "spBv1.0/g/DCMD/n/d"


def json_answer(write: Write) -> dict[str, Value]:
    """A responder: a JSON answer in the String metric `response`, when the device has one."""
    if write.declared.get("response") is not DataType.STRING:
        return {}
    answer = {
        "metric": write.name,
        "status": "error" if write.refusal else "ack",
        "value": str(write.value),
        "ts": write.time,
        "detail": write.refusal,
    }
    return {"response": json.dumps(answer)}


def node(**changes: Any) -> tuple[NodeSimulator, Wire]:
    """A born node: Speed (UInt16, writable) and Mode (String); device d with Setpoint
    (Int32, writable, alias 3) and Reading (Float)."""
    scenario = {
        "group": "g",
        "node": "n",
        "node_metrics": [
            {"name": "Speed", "datatype": "UInt16", "value": 1, "writable": True},
            {"name": "Mode", "datatype": "String", "value": "auto"},
        ],
        "devices": [
            {
                "id": "d",
                "metrics": [
                    {
                        "name": "Setpoint",
                        "datatype": "Int32",
                        "value": 1,
                        "alias": 3,
                        "writable": True,
                    },
                    {"name": "Reading", "datatype": "Float", "value": 0.5},
                ],
            }
        ],
        **changes,
    }
    wire = Wire([])
    simulator = NodeSimulator(
        Broker(),
        Scenario.model_validate(scenario),
        clock=lambda: T + 5,
        connection=lambda _broker, _client: wire,
        respond=json_answer,
    )
    simulator.connect()
    return simulator, wire


def command(wire: Wire, topic: str, *metrics: Metric, datatypes: bool = True) -> None:
    assert wire.handler is not None
    payload = Payload(timestamp=T, metrics=list(metrics))
    wire.handler(Message(topic, encode(payload, strip_datatypes=not datatypes)))


def answers(simulator: NodeSimulator, wire: Wire) -> list[tuple[Topic, Payload]]:
    """The DATA the node published, once its write worker is idle. DATA goes by alias and
    without datatypes: Speed is alias 1, Setpoint alias 3, a response metric alias 4."""
    simulator._writer.submit(lambda: None).result(timeout=5)
    types: dict[int | str, DataType] = {1: DataType.UINT16, 3: DataType.INT32, 4: DataType.STRING}
    found: list[tuple[Topic, Payload]] = []
    for message in wire.messages:
        topic = Topic.parse(message.topic)
        if topic.message_type in (MessageType.NDATA, MessageType.DDATA):
            found.append((topic, decode(message.payload, types)))
    return found


def test_a_write_by_alias_is_applied_and_answered_with_ddata() -> None:
    simulator, wire = node()
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=-42, timestamp=T))
    [(topic, payload)] = answers(simulator, wire)
    assert str(topic) == "spBv1.0/g/DDATA/n/d"
    [metric] = payload.metrics
    assert (metric.alias, metric.name, metric.value) == (3, None, -42)
    assert metric.timestamp == T + 5, "the answer carries the node's own time"
    assert simulator.values[("d", "Setpoint")] == -42


def test_a_write_without_a_datatype_takes_the_birth_type() -> None:
    simulator, wire = node()
    command(wire, NCMD, Metric(name="Speed", datatype=DataType.UINT16, value=7), datatypes=False)
    [(topic, payload)] = answers(simulator, wire)
    assert topic.message_type is MessageType.NDATA
    assert payload.metrics[0].value == 7


def test_writes_it_cant_apply_change_nothing() -> None:
    simulator, wire = node()
    command(wire, DCMD, Metric(name="Reading", datatype=DataType.FLOAT, value=1.5))  # read-only
    command(wire, DCMD, Metric(alias=9, datatype=DataType.INT32, value=1))  # unknown alias
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT64, value=1))  # another datatype
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, is_null=True))  # no value
    command(wire, NCMD, Metric(name="Setpoint", datatype=DataType.INT32, value=1))  # a device's
    assert answers(simulator, wire) == []
    assert simulator.values[("d", "Setpoint")] == 1
    assert len(simulator.commands) == 5, "every command is still recorded"


def test_a_dead_device_takes_no_writes() -> None:
    simulator, wire = node()
    simulator.ddeath("d")
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=5))
    assert answers(simulator, wire) == []


def test_a_write_queued_before_a_device_death_is_not_answered() -> None:
    simulator, wire = node()
    gate = threading.Event()
    simulator._writer.submit(gate.wait)  # the worker is busy: the write waits in its queue
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=5))
    simulator.ddeath("d")
    gate.set()
    assert answers(simulator, wire) == []
    assert simulator.values[("d", "Setpoint")] == 1


def test_writes_wait_for_the_births() -> None:
    simulator, wire = node(births=False)
    command(wire, NCMD, Metric(name="Speed", datatype=DataType.UINT16, value=7))  # no NBIRTH yet
    simulator.nbirth()
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=5))  # no DBIRTH yet
    assert answers(simulator, wire) == []
    assert (simulator.values[(None, "Speed")], simulator.values[("d", "Setpoint")]) == (1, 1)


def test_writes_are_answered_in_the_order_they_arrived() -> None:
    simulator, wire = node()
    for value in range(10, 20):
        command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=value))
    assert [p.metrics[0].value for _, p in answers(simulator, wire)] == list(range(10, 20))
    assert simulator.values[("d", "Setpoint")] == 19


def test_a_rebirth_birth_carries_the_written_value() -> None:
    simulator, wire = node()
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=8))
    answers(simulator, wire)
    simulator.birth()
    dbirth = decode(wire.messages[-1].payload)
    assert [m.value for m in dbirth.metrics if m.name == "Setpoint"] == [8]


def setpoint_device(response: str | None = "response", **setpoint: Any) -> Any:
    """Device d: Setpoint (Int32, alias 3, writable unless told otherwise) and, unless None,
    a String response metric (alias 4)."""
    metrics: list[dict[str, Any]] = [
        {"name": "Setpoint", "datatype": "Int32", "value": 1, "alias": 3, "writable": True}
        | setpoint
    ]
    if response is not None:
        metrics.append({"name": response, "datatype": "String", "value": "", "alias": 4})
    return [{"id": "d", "metrics": metrics}]


def response_of(payload: Payload) -> dict[str, Any]:
    [response] = [m for m in payload.metrics if m.alias == 4]
    return json.loads(str(response.value))


def test_a_write_is_answered_with_its_value_its_id_and_the_response_metric() -> None:
    simulator, wire = node(devices=setpoint_device())
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42, properties=ID))
    [(_, payload)] = answers(simulator, wire)
    echo = payload.metrics[0]
    assert (echo.alias, echo.value, echo.properties) == (3, 42, ID)
    assert response_of(payload) == {
        "metric": "Setpoint",
        "status": "ack",
        "value": "42",
        "ts": T + 5,
        "detail": "",
    }
    answered = next(m.value for m in payload.metrics if m.alias == 4)
    simulator.birth()
    dbirth = decode(wire.messages[-1].payload)
    births = [m.value for m in dbirth.metrics if m.name == "response"]
    assert births == [answered], "a birth carries the last answer"


def test_a_refused_write_is_answered_with_an_error_through_the_response_metric() -> None:
    simulator, wire = node(devices=setpoint_device(writable=False))
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42))
    [(_, payload)] = answers(simulator, wire)
    assert [m.alias for m in payload.metrics] == [4], "no value: nothing changed"
    assert response_of(payload)["status"] == "error"
    assert response_of(payload)["detail"] == "Setpoint is not writable"
    assert simulator.values[("d", "Setpoint")] == 1


def test_the_node_can_suppress_or_corrupt_its_answer() -> None:
    simulator, wire = node(devices=setpoint_device(None, answer="wrong-id"))
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42, properties=ID))
    [(_, payload)] = answers(simulator, wire)
    assert payload.metrics[0].properties == {"requestId": "write-1-wrong"}

    simulator, wire = node(devices=setpoint_device(None, answer="none"))
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42))
    assert answers(simulator, wire) == []
    assert simulator.values[("d", "Setpoint")] == 1, "ignored"

    simulator, wire = node(devices=setpoint_device(answer="wrong-value"))
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42))
    [(_, payload)] = answers(simulator, wire)
    assert payload.metrics[0].value == 1
    assert response_of(payload)["value"] == "1", "the JSON names the value it has"
    assert simulator.values[("d", "Setpoint")] == 1

    simulator, wire = node(devices=setpoint_device(answer="duplicate"))
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42))
    [(_, first), (_, second)] = answers(simulator, wire)
    assert [m.value for m in first.metrics] == [m.value for m in second.metrics]
    assert second.seq == (first.seq or 0) + 1


def test_properties_are_echoed_with_their_types() -> None:
    simulator, wire = node(devices=setpoint_device(None, answer="wrong-id"))
    logged: list[str] = []
    simulator.log = logged.append
    sent = {"n": 5, "q": Typed(DataType.INT32, 192), "s": {"t": True}}
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42, properties=sent))
    [(_, payload)] = answers(simulator, wire)
    assert (payload.metrics[0].value, payload.metrics[0].properties) == (42, sent)
    assert any("no String property to change" in line for line in logged)


def test_a_property_that_cannot_be_encoded_is_not_echoed_and_the_answer_still_goes_out() -> None:
    simulator, wire = node(devices=setpoint_device(None))
    logged: list[str] = []
    simulator.log = logged.append
    message = pb.Payload(timestamp=T)
    metric = message.metrics.add(alias=3, int_value=42)
    metric.properties.keys.extend(["requestId", "opt"])
    metric.properties.values.add(type=DataType.STRING, string_value="w-1")
    metric.properties.values.add(is_null=True)  # no type: allowed outside births
    assert wire.handler is not None
    wire.handler(Message(DCMD, message.SerializeToString()))
    [(_, payload)] = answers(simulator, wire)
    assert (payload.metrics[0].value, payload.metrics[0].properties) == (42, {"requestId": "w-1"})
    assert any("not echoed: property opt of Setpoint" in line for line in logged)


def _undeclared(_write: Write) -> dict[str, Value]:
    return {"Unknown": "x"}


def _wrong_type(_write: Write) -> dict[str, Value]:
    return {"response": 7}


def _raises(_write: Write) -> dict[str, Value]:
    raise ZeroDivisionError


@pytest.mark.parametrize(
    ("respond", "logged_text"),
    [
        (_undeclared, "Unknown='x' is left out: it is not declared"),
        (_wrong_type, "response=7 is left out"),
        (_raises, "the responder failed on a write to Setpoint"),
    ],
)
def test_a_bad_responder_is_logged_and_the_write_still_answered(
    respond: Any, logged_text: str
) -> None:
    simulator, wire = node(devices=setpoint_device())
    simulator.respond = respond
    logged: list[str] = []
    simulator.log = logged.append
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42))
    [(_, payload)] = answers(simulator, wire)
    assert [(m.alias, m.value) for m in payload.metrics] == [(3, 42)]
    assert any(logged_text in line for line in logged), logged
    simulator.birth()
    dbirth = decode(wire.messages[-1].payload)
    assert [m.value for m in dbirth.metrics if m.name == "response"] == [""]


class HeldTimers:
    """Replaces threading.Timer: a delayed answer runs when the test says."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.pending: list[Any] = []
        held = self

        class Timer:
            def __init__(self, _delay: float, action: Any) -> None:
                self.action = action
                self.daemon = False

            def start(self) -> None:
                held.pending.append(self.action)

        monkeypatch.setattr(node_sim_module.threading, "Timer", Timer)


def test_a_delayed_answer_does_not_change_the_node_back_to_an_old_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = HeldTimers(monkeypatch)
    simulator, wire = node(devices=setpoint_device(None, answer_delay=10))
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=42))
    command(wire, DCMD, Metric(alias=3, datatype=DataType.INT32, value=43))
    assert answers(simulator, wire) == []
    assert simulator.values[("d", "Setpoint")] == 43
    timers.pending[0]()
    assert answers(simulator, wire)[0][1].metrics[0].value == 42
    assert simulator.values[("d", "Setpoint")] == 43


def test_a_delayed_answer_never_goes_out_in_a_later_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = HeldTimers(monkeypatch)
    wires: list[Wire] = []

    def connection(_broker: Broker, _client: str) -> Wire:
        wires.append(Wire([]))
        return wires[-1]

    simulator = NodeSimulator(
        Broker(),
        Scenario.model_validate(
            {"group": "g", "node": "n", "devices": setpoint_device(None, answer_delay=10)}
        ),
        clock=lambda: T,
        connection=connection,
        sleep=lambda _seconds: None,
    )
    simulator.connect()
    command(wires[0], DCMD, Metric(alias=3, datatype=DataType.INT32, value=42))
    simulator._writer.submit(lambda: None).result(timeout=5)
    simulator._lost(wires[0])  # the broker went away; the node reconnects, with new births
    assert len(wires) == 2
    timers.pending[0]()
    assert not [m for m in wires[1].messages if "/DDATA/" in m.topic], "answer of the old session"
