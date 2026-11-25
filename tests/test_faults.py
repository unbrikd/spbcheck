"""The fault scenarios in `scenarios/faults-*.yaml`: each one breaks one Sparkplug rule
(or one decode limit, when limits are given), and spbcheck must report exactly that.

The unit test plays each scenario's recording (`spbcheck.record`) into the session tracker.
The broker test plays it against the reference Host through a real Mosquitto, with the
MQTT tap judging the simulator's own connection.
"""

from __future__ import annotations

import time
import uuid
from pathlib import Path

import pytest

from spbcheck.golden import GOLDEN_LIMITS
from spbcheck.host import Host
from spbcheck.mqtt import Broker, Connection
from spbcheck.node_sim import NodeSimulator
from spbcheck.record import record
from spbcheck.scenario import load_scenario
from spbcheck.session import SessionTracker
from spbcheck.tap import Tap

SCENARIOS = Path(__file__).parents[1] / "scenarios"

#: Fault file -> (violation codes the Host reports, whether it asks for a rebirth).
FAULTS: dict[str, tuple[set[str], bool]] = {
    "faults-seq-gap.yaml": ({"seq-gap"}, True),
    "faults-bdseq-will.yaml": ({"ndeath-stale"}, False),
    "faults-ndeath-stale.yaml": ({"ndeath-stale"}, False),
    "faults-ndata-before-nbirth.yaml": ({"data-node-offline"}, True),
    "faults-ddata-before-dbirth.yaml": ({"data-device-offline"}, True),
    "faults-alias-duplicate.yaml": ({"alias-duplicate"}, False),
    "faults-alias-unknown.yaml": ({"metric-unknown", "data-datatype-present"}, True),
    "faults-datatype-change.yaml": ({"metric-datatype-mismatch", "data-datatype-present"}, False),
    "faults-timestamps.yaml": ({"timestamp-missing", "metric-timestamp-missing"}, False),
    "faults-retained.yaml": ({"retained"}, False),
    "faults-malformed.yaml": ({"payload-invalid"}, True),
    "faults-oversized.yaml": ({"payload-over-limit"}, False),
}
#: The decode limits a fault needs, for the Host to report it.
LIMITS = {"faults-oversized.yaml": GOLDEN_LIMITS}
#: Codes the MQTT tap reports on the simulator's connection, where it sees the fault.
TAP_FAULTS: dict[str, list[str]] = {
    "faults-bdseq-will.yaml": ["nbirth-bdseq-will-mismatch"],
    "faults-ndata-before-nbirth.yaml": ["birth-not-first"],
}


def test_every_fault_file_is_checked() -> None:
    assert sorted(FAULTS) == sorted(path.name for path in SCENARIOS.glob("faults-*.yaml"))


@pytest.mark.parametrize("name", sorted(FAULTS))
def test_fault_scenario_reaches_the_host_as_its_fault(name: str) -> None:
    wire = record(load_scenario(SCENARIOS / name))
    tracker = SessionTracker(limits=LIMITS.get(name))
    observations = [tracker.observe(message) for message in wire]
    codes = {v.code for item in observations for v in item.violations}
    rebirth = any(item.request_rebirth is not None for item in observations)
    assert (codes, rebirth) == FAULTS[name]


def _settle(host: Host, quiet: float = 0.5, timeout: float = 15.0) -> None:
    """Wait until the Host has received nothing new for `quiet` seconds."""
    deadline = time.monotonic() + timeout
    seen = -1
    while len(host.observations) != seen and time.monotonic() < deadline:
        seen = len(host.observations)
        time.sleep(quiet)


@pytest.mark.broker
@pytest.mark.parametrize("name", sorted(FAULTS))
def test_reference_host_and_tap_flag_each_fault(name: str, broker: Broker) -> None:
    plan = load_scenario(SCENARIOS / name)
    plan = plan.model_copy(update={"group": f"t-{uuid.uuid4().hex[:8]}"})
    host = Host(broker, host_id=f"h-{plan.group}", groups=(plan.group,), limits=LIMITS.get(name))
    host.start()
    try:
        with Tap(broker.host, broker.port) as tap:
            simulator = NodeSimulator(Broker(tap.url), plan)
            simulator.run()
            _settle(host)  # let the Host's rebirth request and the answer pass
            simulator.disconnect()
            tap.wait_for(lambda t: not t.checker.connections)
            _settle(host)
        codes = {v.code for item in host.observations for v in item.violations}
        rebirth = any(item.request_rebirth is not None for item in host.observations)
        assert (codes, rebirth) == FAULTS[name]
        assert tap.codes() == TAP_FAULTS.get(name, [])
    finally:
        host.stop()
        retained = {item.message.topic for item in host.observations if item.message.retain}
        if retained:
            cleaner = Connection(broker)
            cleaner.connect()
            for topic in retained:
                cleaner.publish(topic, b"", retain=True)
            cleaner.close()
