"""The MQTT tap between real clients and a real Mosquitto."""

from __future__ import annotations

import io
import json
import socket
import uuid

import pytest

from spbcheck.host import Host
from spbcheck.mqtt import Broker, Connection, Will
from spbcheck.node_sim import NodeSimulator
from spbcheck.scenario import Scenario
from spbcheck.tap import Tap

pytestmark = pytest.mark.broker


def scenario(**changes: object) -> Scenario:
    base = {
        "group": f"t-{uuid.uuid4().hex[:8]}",
        "node": "n",
        "devices": [{"id": "d", "metrics": [{"name": "m", "datatype": "Int32", "value": 1}]}],
    }
    return Scenario.model_validate(base | changes)


def errors(tap: Tap) -> list[str]:
    return [
        f"{f.client_id}: {v.code}: {v.detail}"
        for f in tap.findings
        for v in f.violations
        if v.severity.value == "error"
    ]


def test_spbcheck_node_and_host_are_clean_through_the_tap(broker: Broker) -> None:
    sink = io.StringIO()
    with Tap(broker.host, broker.port, sink=sink) as tap:
        via = Broker(tap.url)
        plan = scenario()
        host = Host(via, host_id=f"h-{uuid.uuid4().hex[:8]}", groups=(plan.group,))
        host.start()
        simulator = NodeSimulator(via, plan)
        simulator.connect()
        simulator.data({"m": 2}, "d")
        simulator.disconnect()  # clean: NDEATH then DISCONNECT
        simulator.connect()  # reconnect: bdSeq must be incremented
        simulator.disconnect(crash=True)
        host.stop()
        tap.wait_for(lambda t: not t.checker.connections)
        assert errors(tap) == []
        assert tap.errors == []
    records = [json.loads(line) for line in sink.getvalue().splitlines()]
    assert [r for r in records if r["record"] == "finding"] == []
    assert tap.records == []  # with a sink, nothing is kept in memory
    connects = [r for r in records if r.get("type") == "CONNECT"]
    assert [(r["protocol"], r["will"].get("bdseq")) for r in connects] == [
        ("5.0", None),  # the Host: a STATE Will
        ("3.1.1", 0),
        ("3.1.1", 1),
    ]
    subacks = [r for r in records if r.get("type") == "SUBACK"]
    assert subacks
    assert all(r["from"] == "broker" and r["after_ms"] >= 0 for r in subacks)
    closes = [(r["role"], r["births"], r["disconnect"]) for r in records if r["record"] == "close"]
    assert sorted(closes, key=str) == sorted(
        [("host", 0, 0), ("edge", 1, 0), ("edge", 1, None)], key=str
    )


def test_tap_reports_a_broken_edge_node(broker: Broker) -> None:
    with Tap(broker.host, broker.port) as tap:
        group = f"t-{uuid.uuid4().hex[:8]}"
        client = Connection(Broker(tap.url))
        # Will retained at QoS 0, and no NCMD subscription.
        client.connect(Will(f"spBv1.0/{group}/NDEATH/n", b"\xff", qos=0, retain=True))
        client.publish(f"spBv1.0/{group}/NDATA/n", b"", qos=0)
        client.close()
        tap.wait_for(lambda t: not t.checker.connections)
        assert tap.codes() == [
            "will-payload-invalid",
            "will-retain",
            "will-qos",
            "birth-not-first",
            "disconnect-without-death",
            "edge-never-born",
        ]
        # Without a sink the records stay in memory, findings included.
        assert sum(r["record"] == "finding" for r in tap.records) == 4


def test_tap_reports_a_second_connection_with_the_same_descriptor(broker: Broker) -> None:
    plan = scenario()
    with Tap(broker.host, broker.port) as tap:
        first = NodeSimulator(Broker(tap.url), plan)
        first.connect()
        # Same group/node, different MQTT client id, so the broker keeps both.
        second = Connection(Broker(tap.url))
        try:
            second.connect(Will(f"spBv1.0/{plan.group}/NDEATH/n", b"", qos=1))
            tap.wait_for(lambda t: "descriptor-duplicate" in t.codes())
        finally:
            second.close(force=True)
            first.disconnect()


def test_tap_cli_rejects_a_bad_upstream() -> None:
    from typer.testing import CliRunner

    from spbcheck.cli import app

    result = CliRunner().invoke(app, ["tap", "no-port"])
    assert result.exit_code != 0


def test_tap_survives_garbage_and_unreachable_broker(broker: Broker) -> None:
    with (
        Tap(broker.host, broker.port) as tap,
        socket.create_connection(("127.0.0.1", tap.port)) as raw,
    ):
        raw.sendall(b"\x10\x07\x00\x04XXXX\x04")
        raw.shutdown(socket.SHUT_WR)
        raw.recv(10)
    assert tap.errors
    assert "unsupported protocol" in tap.errors[0]
    with socket.socket() as spare:
        spare.bind(("127.0.0.1", 0))
        dead_port = spare.getsockname()[1]
    with Tap("127.0.0.1", dead_port) as dead:
        with socket.create_connection(("127.0.0.1", dead.port)) as raw:
            assert raw.recv(10) == b""
        assert dead.errors
        assert "cannot reach broker" in dead.errors[0]
        dead.wait_for(lambda t: any(r["record"] == "unreachable" for r in t.records))
        record = next(r for r in dead.records if r["record"] == "unreachable")
        assert isinstance(record["ms"], int)
        assert record["error"]
    json.dumps(tap.errors)


def test_an_unreachable_record_has_the_time_of_the_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1000]

    def slow_failure(*_args: object, **_kwargs: object) -> socket.socket:
        now[0] += 10_000  # a broker that doesn't answer: the connect times out
        raise TimeoutError("timed out")

    with Tap("127.0.0.1", 1, clock=lambda: now[0]) as tap:
        monkeypatch.setattr(socket, "create_connection", slow_failure)
        with socket.socket() as raw:
            raw.connect(("127.0.0.1", tap.port))
            tap.wait_for(lambda t: any(r["record"] == "unreachable" for r in t.records))
    assert [r["ms"] for r in tap.records if r["record"] == "unreachable"] == [1000]
