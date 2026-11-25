"""Behaviour probes against spbcheck's own Edge Node and Host, and against broken ones."""

from __future__ import annotations

import json
import threading
import uuid

import pytest

from spbcheck.host import Host
from spbcheck.mqtt import Broker, Connection
from spbcheck.node_sim import NodeSimulator
from spbcheck.probes import (
    probe_host_seq_gap,
    probe_host_state_republish,
    probe_primary_host_offline,
    probe_primary_host_wait,
    probe_rebirth,
)
from spbcheck.scenario import Scenario

pytestmark = pytest.mark.broker


def plan(host_id: str | None = None) -> Scenario:
    return Scenario.model_validate(
        {
            "group": f"t-{uuid.uuid4().hex[:8]}",
            "node": "n",
            "primary_host_id": host_id,
            "devices": [
                {"id": "d1", "metrics": [{"name": "a", "datatype": "Int32", "value": 1}]},
                {"id": "d2", "metrics": [{"name": "b", "datatype": "Int32", "value": 2}]},
            ],
        }
    )


def in_background(simulator: NodeSimulator) -> None:
    threading.Thread(target=simulator.connect, daemon=True).start()


def test_simulator_waits_for_a_valid_primary_host(broker: Broker) -> None:
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    scenario = plan(host_id)
    simulator = NodeSimulator(broker, scenario)
    try:
        result = probe_primary_host_wait(
            broker, scenario.group, host_id, lambda: in_background(simulator), settle=1.5
        )
        assert result.codes == []
    finally:
        simulator.disconnect()


def test_node_without_primary_host_wait_fails_the_probe(broker: Broker) -> None:
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    scenario = plan(None)  # ignores the Primary Host entirely
    simulator = NodeSimulator(broker, scenario)
    try:
        result = probe_primary_host_wait(
            broker, scenario.group, host_id, lambda: in_background(simulator), settle=1.5
        )
        assert result.codes == ["primary-host-wait"]
    finally:
        simulator.disconnect()


def test_simulator_leaves_and_returns_with_its_primary_host(broker: Broker) -> None:
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    scenario = plan(host_id)
    simulator = NodeSimulator(broker, scenario)
    try:
        result = probe_primary_host_offline(
            broker, scenario.group, "n", host_id, lambda: in_background(simulator)
        )
        assert result.codes == []
        assert simulator.bdseq == 1  # one new CONNECT
    finally:
        simulator.disconnect()


def test_node_ignoring_offline_state_fails_the_probe(broker: Broker) -> None:
    host_id = f"h-{uuid.uuid4().hex[:8]}"
    scenario = plan(host_id)
    simulator = NodeSimulator(broker, scenario)
    simulator._host_state = lambda _message: simulator._host_online.set()  # type: ignore[method-assign]
    try:
        result = probe_primary_host_offline(
            broker, scenario.group, "n", host_id, lambda: in_background(simulator), timeout=4
        )
        assert result.codes == ["primary-host-offline-ignored"]
    finally:
        simulator.disconnect()


def test_rebirth_probe(broker: Broker) -> None:
    scenario = plan()
    simulator = NodeSimulator(broker, scenario)
    simulator.connect()
    try:
        assert probe_rebirth(broker, scenario.group, "n", ("d1", "d2")).codes == []
        simulator.scenario = scenario.model_copy(update={"devices": scenario.devices[:1]})
        result = probe_rebirth(broker, scenario.group, "n", ("d1", "d2"), timeout=3)
        assert result.codes == ["rebirth-incomplete"]
    finally:
        simulator.disconnect()


def test_rebirth_probe_without_answer(broker: Broker) -> None:
    result = probe_rebirth(broker, f"t-{uuid.uuid4().hex[:8]}", "nobody", (), timeout=2)
    assert result.codes == ["rebirth-ignored"]


def test_reference_host_republishes_its_state(broker: Broker) -> None:
    host = Host(broker, host_id=f"h-{uuid.uuid4().hex[:8]}", groups=("none",))
    host.start()
    try:
        assert probe_host_state_republish(broker, host.host_id or "").codes == []
    finally:
        host.stop()
        cleaner = Connection(broker)
        cleaner.connect()
        cleaner.publish(f"spBv1.0/STATE/{host.host_id}", b"", qos=1, retain=True)
        cleaner.close()


def test_missing_host_fails_the_republish_probe(broker: Broker) -> None:
    result = probe_host_state_republish(broker, f"h-{uuid.uuid4().hex[:8]}", timeout=1)
    assert result.codes == ["host-birth-missing"]


def test_reference_host_has_no_reorder_timeout(broker: Broker) -> None:
    """spbcheck's Host requests a rebirth at once (no Reorder Timeout configured)."""
    group = f"t-{uuid.uuid4().hex[:8]}"
    host = Host(broker, host_id=f"h-{uuid.uuid4().hex[:8]}", groups=(group,))
    host.start()
    try:
        result = probe_host_seq_gap(broker, group, reorder_timeout=2.0, settle=0.5)
        assert result.codes == ["host-reorder-too-early", "host-reorder-rebirth-after-fill"]
        immediate = probe_host_seq_gap(broker, group, reorder_timeout=0.0, settle=0.5)
        assert "host-reorder-no-rebirth" not in immediate.codes
    finally:
        host.stop()


def test_probe_cli(broker: Broker) -> None:
    from typer.testing import CliRunner

    from spbcheck.cli import app

    runner = CliRunner()
    host = Host(broker, host_id=f"h-{uuid.uuid4().hex[:8]}", groups=("none",))
    host.start()
    try:
        ok = runner.invoke(app, ["probe", "host-state", host.host_id or "", "--broker", broker.url])
        assert ok.exit_code == 0, ok.output
        assert json.loads(ok.stdout)["ok"] is True
    finally:
        host.stop()
        cleaner = Connection(broker)
        cleaner.connect()
        cleaner.publish(f"spBv1.0/STATE/{host.host_id}", b"", qos=1, retain=True)
        cleaner.close()
    group = f"t-{uuid.uuid4().hex[:8]}"
    failed = runner.invoke(
        app, ["probe", "rebirth", group, "nobody", "--timeout", "1", "--broker", broker.url]
    )
    assert failed.exit_code == 1
    assert json.loads(failed.stdout)["violations"][0]["code"] == "rebirth-ignored"
    gap = runner.invoke(
        app, ["probe", "seq-gap", group, "--reorder-timeout", "0.5", "--broker", broker.url]
    )
    assert json.loads(gap.stdout)["violations"][0]["code"] == "host-reorder-no-rebirth"
