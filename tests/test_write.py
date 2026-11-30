"""Host writes (NCMD/DCMD): the form on the wire, the faults, and the wait for the answer."""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from typing import ClassVar

import pytest
from typer.testing import CliRunner

from spbcheck import host as host_module
from spbcheck.cli import app, parse_metric
from spbcheck.codec import DataType, Metric, Payload, decode, encode
from spbcheck.host import Host
from spbcheck.mqtt import Broker, Connection, Will
from spbcheck.session import Check, Message, Observation, SessionTracker
from spbcheck.topic import Topic

T = 1_700_000_000_000
DCMD = "spBv1.0/g/DCMD/n/d"


class Recorder(Connection):
    """A connection without a broker that keeps what is published and hands in messages."""

    made: ClassVar[list[Recorder]] = []
    #: Plays the Edge Node: given each publish, returns the messages it answers with.
    node: ClassVar[Callable[[Message], list[tuple[str, Payload]]] | None] = None

    def __init__(self, broker: Broker, client_id: str | None = None, mqtt5: bool = False) -> None:
        self.published: list[Message] = []
        self.handler: Callable[[Message], None] | None = None
        Recorder.made.append(self)

    def on_message(self, handler: Callable[[Message], None]) -> None:
        self.handler = handler

    def on_lost(self, handler: Callable[[], None]) -> None:
        pass

    def connect(self, will: Will | None = None) -> None:
        pass

    def subscribe(self, *filters: str, qos: int = 1) -> None:
        pass

    def publish(
        self, topic: str, payload: bytes, qos: int = 0, retain: bool = False, wait: bool = True
    ) -> None:
        self.published.append(Message(topic, payload, qos=qos, retain=retain))
        for answer_topic, answer in Recorder.node(self.published[-1]) if Recorder.node else []:
            self.deliver(answer_topic, answer)

    def close(self, force: bool = False) -> None:
        pass

    @property
    def connected(self) -> bool:
        return True

    def deliver(self, topic: str, payload: Payload) -> None:
        assert self.handler is not None
        self.handler(Message(topic, encode(payload), received_ns=T * 1_000_000))


def births() -> list[tuple[str, Payload]]:
    """A node with aliases and one device: Setpoint Int32 (alias 3), Ratio Float (alias 4)."""
    return [
        (
            "spBv1.0/g/NBIRTH/n",
            Payload(
                timestamp=T,
                seq=0,
                metrics=[
                    Metric(name="bdSeq", datatype=DataType.INT64, value=0, timestamp=T),
                    Metric(
                        name="Node Control/Rebirth",
                        datatype=DataType.BOOLEAN,
                        value=False,
                        timestamp=T,
                    ),
                ],
            ),
        ),
        (
            "spBv1.0/g/DBIRTH/n/d",
            Payload(
                timestamp=T,
                seq=1,
                metrics=[
                    Metric(name="Setpoint", alias=3, datatype=DataType.INT32, value=1, timestamp=T),
                    Metric(name="Ratio", alias=4, datatype=DataType.FLOAT, value=0.5, timestamp=T),
                ],
            ),
        ),
    ]


def ddata(seq: int, alias: int, datatype: DataType, value: object) -> Payload:
    metric = Metric(alias=alias, datatype=datatype, value=value, timestamp=T)  # type: ignore[arg-type]
    return Payload(timestamp=T, seq=seq, metrics=[metric])


@pytest.fixture(autouse=True)
def recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    Recorder.made, Recorder.node = [], None
    monkeypatch.setattr(host_module, "Connection", Recorder)


def started(born: bool = True) -> tuple[Host, Recorder]:
    host = Host(Broker(), groups=("g",))
    host.start()
    wire = Recorder.made[-1]
    for topic, payload in births() if born else []:
        wire.deliver(topic, payload)
    return host, wire


def judged(sent: Message) -> set[str]:
    """What a Host that saw the births says about the command."""
    tracker = SessionTracker()
    for topic, payload in births():
        tracker.observe(Message(topic, encode(payload), received_ns=T * 1_000_000))
    return {v.code for v in tracker.observe(sent).violations}


def test_a_write_by_name_goes_out_in_the_sparkplug_form() -> None:
    host, wire = started()
    command = host.write("g", "n", {"Setpoint": 7}, "d")
    sent = wire.published[-1]
    assert (sent.topic, sent.qos, sent.retain) == (DCMD, 0, False)
    payload = decode(sent.payload, {3: DataType.INT32})
    assert payload.seq is None
    assert payload.timestamp is not None
    (metric,) = payload.metrics
    assert (metric.name, metric.alias, metric.datatype_on_wire, metric.value) == (None, 3, False, 7)
    assert judged(sent) == set()
    assert [(t.name, t.alias, t.datatype, t.value) for t in command.targets] == [
        ("Setpoint", 3, DataType.INT32, 7)
    ]


@pytest.mark.parametrize(
    ("values", "device", "options", "codes"),
    [
        ({"Setpoint": 7}, "d", {"retain": True}, {"retained"}),
        ({"Setpoint": 7}, "d", {"seq": 5}, {"seq-unexpected"}),
        ({"Setpoint": 7}, "d", {"timestamp": False}, {"timestamp-missing"}),
        ({"Setpoint": 7}, "d", {"by_name": True}, {"alias-name-in-data"}),
        (
            {99: 7},
            "d",
            {"datatypes": {99: DataType.INT32}, "datatypes_on_wire": True},
            {"command-metric-unknown", "data-datatype-present"},
        ),
        (
            {"Setpoint": 7},
            "d",
            {"datatypes": {"Setpoint": DataType.INT64}, "datatypes_on_wire": True},
            {"command-datatype-mismatch", "data-datatype-present"},
        ),
        ({3: 7}, "other", {"datatypes": {3: DataType.INT32}}, {"command-unknown-device"}),
    ],
)
def test_each_write_fault_is_what_a_host_reports(
    values: dict[str | int, int],
    device: str,
    options: dict[str, object],
    codes: set[str],
) -> None:
    host, wire = started()
    host.write("g", "n", values, device, **options)  # type: ignore[arg-type]
    assert judged(wire.published[-1]) == codes


def test_a_write_needs_a_datatype() -> None:
    host, _ = started(born=False)
    with pytest.raises(ValueError, match="no datatype"):
        host.write("g", "n", {"Setpoint": 7}, "d")
    with pytest.raises(ValueError, match="no name"):
        host.write("g", "n", {3: 7}, "d", datatypes={3: DataType.INT32}, by_name=True)


def test_the_result_is_the_data_after_the_command_with_every_value() -> None:
    host, wire = started()
    wire.deliver("spBv1.0/g/DDATA/n/d", ddata(2, 3, DataType.INT32, 7))  # before: not the answer
    command = host.write("g", "n", {"Setpoint": 7, "Ratio": 0.1}, "d")
    with pytest.raises(TimeoutError):
        host.wait_for_result(command, 0.05)
    wire.deliver("spBv1.0/g/DDATA/n/d", ddata(3, 3, DataType.INT32, 1))  # another value
    wire.deliver("spBv1.0/g/DDATA/n/d", ddata(3, 4, DataType.FLOAT, 0.5))
    with pytest.raises(TimeoutError):
        host.wait_for_result(command, 0.05)
    wire.deliver("spBv1.0/g/DDATA/n/d", ddata(3, 3, DataType.INT32, 7))
    wire.deliver("spBv1.0/g/DDATA/n/other", ddata(4, 4, DataType.FLOAT, 0.1))  # not the device
    with pytest.raises(TimeoutError):  # one value of two is not the answer yet
        host.wait_for_result(command, 0.05)
    wire.deliver("spBv1.0/g/DDATA/n/d", ddata(5, 4, DataType.FLOAT, 0.1))
    assert [a.message.topic for a in host.wait_for_result(command, 0.05)] == [
        "spBv1.0/g/DDATA/n/d",
        "spBv1.0/g/DDATA/n/d",
    ]
    both = Payload(
        timestamp=T,
        seq=6,
        metrics=[
            Metric(alias=4, datatype=DataType.FLOAT, value=0.1, timestamp=T),
            Metric(alias=3, datatype=DataType.INT32, value=7, timestamp=T),
        ],
    )
    again = host.write("g", "n", {"Setpoint": 7, "Ratio": 0.1}, "d")
    wire.deliver("spBv1.0/g/DDATA/n/d", both)
    (answer,) = host.wait_for_result(again, 0.05)  # one message may carry both
    assert answer.payload is not None
    assert answer.payload.seq == 6


@pytest.mark.parametrize(
    ("spec", "parsed"),
    [
        ("3:Int32=-7", (3, DataType.INT32, -7)),
        ("Setpoint:DOUBLE=20.5", ("Setpoint", DataType.DOUBLE, 20.5)),
        ("a:b:Boolean=true", ("a:b", DataType.BOOLEAN, True)),
        ("Name:String=x=y", ("Name", DataType.STRING, "x=y")),
        ("4:UInt64=18446744073709551615", (4, DataType.UINT64, 2**64 - 1)),
        ("5:Int16Array=[-1, 2]", (5, DataType.INT16ARRAY, [-1, 2])),
        ("B:BooleanArray=[true,false]", ("B", DataType.BOOLEANARRAY, [True, False])),
        ('F:FloatArray=[1.5,{"float":"nan"}]', ("F", DataType.FLOATARRAY, [1.5, math.nan])),
    ],
)
def test_metric_specs(spec: str, parsed: tuple[object, ...]) -> None:
    # Compared as text so a NaN element matches.
    assert repr(parse_metric(spec)) == repr(parsed)


@pytest.mark.parametrize(
    "arguments",
    [
        ["--metric", "3=7"],
        ["--metric", ":Int32=7"],
        ["--metric", "3:Nope=7"],
        ["--metric", "3:Int32=x"],
        ["--metric", "3:Boolean=1"],
        ["--metric", ""],
        ["--metric", "3:UInt8=300"],  # parses, but is out of range
        ["--metric", "3:Int8Array=[300]"],
        ["--metric", "3:DoubleArray=[" + "9" * 400 + "]"],
        ["--metric", "3:Int8Array=1"],
        ["--metric", "3:Int8Array=[1"],
        ["--metric", "3:StringArray=[[1]]"],
        ["--raw", "fff"],  # not whole bytes
    ],
)
def test_bad_input_is_a_usage_error(arguments: list[str]) -> None:
    result = CliRunner().invoke(app, ["write", "g", "n", *arguments, "--broker", "mqtt://x"])
    assert result.exit_code == 2
    assert Recorder.made == []  # refused before connecting


def test_the_cli_sends_the_metrics_as_given() -> None:
    arguments = ["write", "g", "n", "--device", "d", "--broker", "mqtt://x"]
    result = CliRunner().invoke(app, [*arguments, "--metric", "3:Int32=7", "--metric", "R:Float=1"])
    assert result.exit_code == 0, result.output
    record = json.loads(result.stdout)
    assert record["topic"] == DCMD
    assert "data" not in record
    assert [(m["name"], m["alias"], m["value"]) for m in record["written"]] == [
        (None, 3, 7),
        ("R", None, 1.0),
    ]
    sent = Recorder.made[-1].published[-1]
    metrics = decode(sent.payload, {3: DataType.INT32, "R": DataType.FLOAT}).metrics
    assert [(m.name, m.alias, m.datatype_on_wire) for m in metrics] == [
        (None, 3, False),
        ("R", None, False),
    ]


def test_the_cli_sends_raw_bytes_and_reports_a_missing_answer() -> None:
    arguments = ["write", "g", "n", "--broker", "mqtt://x"]
    raw = CliRunner().invoke(app, [*arguments, "--raw", "ffff", "--retain"])
    assert raw.exit_code == 0, raw.output
    sent = Recorder.made[-1].published[-1]
    assert (sent.topic, sent.payload, sent.retain) == ("spBv1.0/g/NCMD/n", b"\xff\xff", True)
    waited = CliRunner().invoke(app, [*arguments, "--metric", "3:Int32=7", "--wait", "0.05"])
    assert waited.exit_code == 1
    assert CliRunner().invoke(app, arguments).exit_code == 2  # nothing to send


def test_the_cli_prints_the_answer_with_the_written_values() -> None:
    def node(sent: Message) -> list[tuple[str, Payload]]:
        if "/DCMD/" not in sent.topic:
            return []
        metric = decode(sent.payload, {3: DataType.INT32, 5: DataType.INT16ARRAY}).metrics[0]
        assert metric.alias is not None
        assert metric.datatype is not None
        return [("spBv1.0/g/DDATA/n/d", ddata(9, metric.alias, metric.datatype, metric.value))]

    Recorder.node = node
    arguments = ["write", "g", "n", "--device", "d", "--broker", "mqtt://x", "--wait", "1"]
    result = CliRunner().invoke(app, [*arguments, "--metric", "3:Int32=7"])
    assert result.exit_code == 0, result.output
    (data,) = json.loads(result.stdout)["data"]
    assert data["topic"] == "spBv1.0/g/DDATA/n/d"
    assert data["payload"]["metrics"][0]["value"] == 7

    arr = CliRunner().invoke(app, [*arguments, "--metric", "5:Int16Array=[-1, 2]"])
    assert arr.exit_code == 0, arr.output
    (arr_data,) = json.loads(arr.stdout)["data"]
    assert arr_data["payload"]["metrics"][0]["value"] == [-1, 2]


def test_a_node_without_aliases_is_written_and_answers_by_name() -> None:
    host = Host(Broker(), groups=("g",))
    host.start()
    wire = Recorder.made[-1]
    for topic, payload in births():
        for metric in payload.metrics:
            metric.alias = None
        wire.deliver(topic, payload)
    command = host.write("g", "n", {"Setpoint": 7}, "d")
    (metric,) = decode(wire.published[-1].payload, {"Setpoint": DataType.INT32}).metrics
    assert (metric.name, metric.alias) == ("Setpoint", None)
    answer = Payload(
        timestamp=T,
        seq=2,
        metrics=[Metric(name="Setpoint", datatype=DataType.INT32, value=7, timestamp=T)],
    )
    wire.deliver("spBv1.0/g/DDATA/n/d", answer)
    assert len(host.wait_for_result(command, 0.05)) == 1


def test_copies_send_the_same_command_again() -> None:
    host, wire = started()
    host.write("g", "n", {"Setpoint": 7}, "d", copies=2)
    first, second = wire.published[-2:]
    assert (first.topic, first.payload) == (second.topic, second.payload) == (DCMD, first.payload)
    arguments = ["write", "g", "n", "--device", "d", "--broker", "mqtt://x", "--copies", "3"]
    assert CliRunner().invoke(app, [*arguments, "--metric", "3:Int32=7"]).exit_code == 0
    assert len({m.payload for m in Recorder.made[-1].published}) == 1
    assert len(Recorder.made[-1].published) == 3
    assert CliRunner().invoke(app, [*arguments, "--raw", "ffff"]).exit_code == 0
    assert [m.payload for m in Recorder.made[-1].published] == [b"\xff\xff"] * 3
    assert CliRunner().invoke(app, [*arguments[:-1], "0", "--raw", "ffff"]).exit_code == 2


def test_a_host_runs_the_checks_it_is_given() -> None:
    class Births(Check):
        def birth(self, result: Observation, topic: Topic, payload: Payload) -> None:
            result.extra["births"] = topic.message_type.value

    host = Host(Broker(), groups=("g",), checks=[Births()])
    host.start()
    Recorder.made[-1].deliver(*births()[0])
    assert host.observations[-1].to_json()["births"] == "NBIRTH"
