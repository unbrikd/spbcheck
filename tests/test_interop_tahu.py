"""Cross-check spbcheck against released Eclipse Tahu Java.

These tests run the self-contained harness in `interop/tahu-java` (built by
`make test-interop`) in a pinned JRE container next to a private Mosquitto.
Every known disagreement is pinned by a constant or comment below; a new one fails.
"""

from __future__ import annotations

import json
import os
import queue
import shutil
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from conftest import RestartableBroker, streaming_meter, wire_fields

from spbcheck.codec import decode, payload_to_json
from spbcheck.connection import Role
from spbcheck.golden import command_cases
from spbcheck.host import Host, rebirth_command, state_payload
from spbcheck.mqtt import Broker, Connection
from spbcheck.node_sim import NodeSimulator
from spbcheck.probes import (
    check_broker_walk,
    probe_host_seq_gap,
    probe_host_state_republish,
    probe_primary_host_offline,
    probe_primary_host_wait,
    probe_rebirth,
)
from spbcheck.record import record
from spbcheck.scenario import Scenario, SleepStep, load_scenario
from spbcheck.session import Observation, Severity
from spbcheck.tap import Tap
from spbcheck.topic import MessageType

pytestmark = pytest.mark.interop

ROOT = Path(__file__).parents[1]
JAR = ROOT / "interop/tahu-java/target/tahu-interop.jar"
JRE_IMAGE = (
    "eclipse-temurin:17-jre@sha256:a9b54b51aaa867507be76277a98c6b11b99515cac6330891b534d070f607214c"
)
GOLDEN = ROOT / "golden"
FAULTS = ROOT / "scenarios"

#: Invalid golden cases Tahu Java accepts: it reads a wrong value field or a missing value
#: as a default instead of rejecting it. spbcheck stays strict. Every other one must fail.
TAHU_ACCEPTS_INVALID = {
    "invalid_value_field_mismatch.bin",
    "invalid_value_missing.bin",
    "invalid_null_with_value.bin",
    # Malformed arrays (docs/tahu.md F12): Tahu reads a wrong value field as an empty array,
    # ignores bytes after the bits, drops a last string without its NUL and replaces bytes
    # that are not UTF-8.
    "invalid_array_value_field_mismatch.bin",
    "invalid_booleanarray_long.bin",
    "invalid_stringarray_no_nul.bin",
    "invalid_stringarray_not_utf8.bin",
    # Malformed properties (docs/tahu.md F13): Tahu keeps the last of a repeated key, reads
    # null with a value as null, and a wrong or missing value field as a default.
    "invalid_property_key_twice.bin",
    "invalid_property_null_with_value.bin",
    "invalid_property_set_field_mismatch.bin",
    "invalid_property_set_list_field_mismatch.bin",
    "invalid_property_value_field_mismatch.bin",
    "invalid_property_value_missing.bin",
}

#: Valid golden cases Tahu can neither decode (it drops the metric) nor encode: it has no
#: UUID property type (F13).
TAHU_CANNOT_READ = {"properties_uuid.bin"}

#: Golden cases Tahu decodes to other values (docs/tahu.md F11): file -> metric -> Tahu's.
#: Tahu reads a UInt8Array byte of 128 or more as a negative number.
TAHU_DECODES_DIFFERENTLY = {"array_uint8_edges.bin": {"m": [0, 23, 127, -128, -6, -1]}}

#: What the MQTT tap finds on Tahu's own connections. Empty = clean.
TAHU_EDGE_TAP_FINDINGS: list[str] = []
TAHU_HOST_TAP_FINDINGS: list[str] = []
#: A clean Tahu Host stop: its offline STATE reuses the CONNECT time (docs/tahu.md F9).
TAHU_HOST_CLEAN_STOP_TAP_FINDINGS = ["state-death-timestamp"]
#: Codes the behaviour probes report for Tahu. Empty = behaves correctly.
TAHU_EDGE_PROBE_FINDINGS: dict[str, list[str]] = {
    "primary-host-wait": [],
    "primary-host-offline": [],
    "rebirth": [],
}
TAHU_HOST_PROBE_FINDINGS: dict[str, list[str]] = {
    "host-state-republish": [],
    "host-seq-gap": [],
}
#: Fault scenarios (node id = file name without `faults-`) the Tahu Host answers with a
#: rebirth request, and those whose faulty DDATA it passes on as data (docs/tahu.md F7).
TAHU_HOST_FAULT_REBIRTH = {"seq-gap", "ndata-before-nbirth", "ddata-before-dbirth"}
TAHU_HOST_ACCEPTS_FAULTY_DATA = {"alias-unknown", "datatype-change", "retained", "timestamps"}
#: Fault scenarios whose only DDATA is the faulty one.
FAULTY_DATA = {"alias-unknown", "datatype-change", "malformed", "retained", "timestamps"}


#: How long a Tahu container may take to start: `docker run`, the JVM and its first MQTT
#: connection. Locally that is about a second; on loaded CI runners it took more than 30 s.
#: Tests start timing Tahu's behaviour only once it has connected.
START_TIMEOUT = 120.0
#: Seconds each Tahu Edge Node or Host took to connect, reported at the end of the module.
START_TIMES: list[float] = []


@pytest.fixture(scope="module")
def jar(request: pytest.FixtureRequest) -> Iterator[Path]:
    if shutil.which("docker") is None or not JAR.is_file():
        if os.environ.get("CI"):
            pytest.fail("interop tests need Docker and the built harness (make test-interop)")
        pytest.skip("run `make test-interop` to build the Tahu harness")
    # Pull the JRE here, so a download never counts against a test's timeout.
    if subprocess.run(["docker", "image", "inspect", JRE_IMAGE], capture_output=True).returncode:
        subprocess.run(["docker", "pull", "-q", JRE_IMAGE], check=True)
    yield JAR
    if START_TIMES:
        reporter = request.config.pluginmanager.get_plugin("terminalreporter")
        if reporter is not None:
            reporter.write_line(
                f"Tahu start-up: {len(START_TIMES)} containers, "
                f"median {sorted(START_TIMES)[len(START_TIMES) // 2]:.1f} s, "
                f"max {max(START_TIMES):.1f} s"
            )


def java(
    *args: str,
    env: dict[str, str] | None = None,
    mounts: tuple[Path, ...] = (),
    name: str | None = None,
) -> list[str]:
    command = [
        "docker",
        "run",
        "--rm",
        "--init",
        "--network",
        "host",
        "-u",
        str(os.getuid()),
        "-e",
        "HOME=/tmp",
    ]
    command += ["-v", f"{ROOT}:{ROOT}:ro", "-w", str(ROOT)]
    for mount in mounts:
        command += ["-v", f"{mount}:{mount}"]
    for key, value in (env or {}).items():
        command += ["-e", f"{key}={value}"]
    if name:
        command += ["--name", name]
    return [*command, JRE_IMAGE, "java", "-jar", str(JAR), *args]


def tahu_url(broker: Broker) -> str:
    return f"tcp://{broker.host}:{broker.port}"


def group() -> str:
    return f"tahu-{uuid.uuid4().hex[:8]}"


class Tahu:
    """A Tahu Edge Node or Host in its own container. It prints one JSON event per line on
    stdout, `connect` first; its stderr goes to `log`."""

    def __init__(self, command: str, env: dict[str, str], log: Path) -> None:
        self.command = command
        self.container = f"spbcheck-tahu-{uuid.uuid4().hex[:12]}"
        self.log = log
        with log.open("w", encoding="utf-8") as stderr:
            self.process = subprocess.Popen(
                java(command, env=env, name=self.container),
                text=True,
                stdout=subprocess.PIPE,
                stderr=stderr,
            )
        # A reader thread, so a wait for an event ends at its timeout even if Tahu hangs.
        self._events: queue.Queue[dict[str, object] | None] = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        assert self.process.stdout is not None
        try:
            for line in self.process.stdout:
                self._events.put(json.loads(line))
        finally:
            self._events.put(None)  # also on a non-JSON line: the test fails at once

    def read_events(self, until: str, timeout: float) -> list[dict[str, object]]:
        """The events up to and including the first `until`."""
        events: list[dict[str, object]] = []
        deadline = time.monotonic() + timeout
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                event = self._events.get(timeout=remaining)
            except queue.Empty:
                break
            if event is None:
                self._events.put(None)
                raise AssertionError(f"Tahu {self.command} exited before {until}: {events}")
            events.append(event)
            if event["event"] == until:
                return events
        raise AssertionError(f"Tahu {self.command} never reported {until} in {timeout} s: {events}")

    def wait(self, timeout: float = 30) -> list[dict[str, object]]:
        """Wait for Tahu to exit; return the events it printed since the last read."""
        self.process.wait(timeout=timeout)
        events: list[dict[str, object]] = []
        while (event := self._events.get(timeout=timeout)) is not None:
            events.append(event)
        self._events.put(None)
        return events

    def terminate(self) -> None:
        self.process.terminate()  # --init forwards the signal to the JVM

    def stop(self) -> None:
        if self.process.poll() is None:
            self.terminate()
        try:
            self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            # A `docker run` client that doesn't exit leaves its container running.
            subprocess.run(["docker", "rm", "-f", self.container], capture_output=True)
            self.process.wait(timeout=30)


Spawn = Callable[[str, dict[str, str]], Tahu]


@pytest.fixture
def spawn(tmp_path: Path) -> Iterator[Spawn]:
    """Starts a Tahu `edge` or `host` and returns once it has connected to the broker."""
    started: list[Tahu] = []

    def start(command: str, env: dict[str, str]) -> Tahu:
        tahu = Tahu(command, env, tmp_path / f"tahu-{len(started) + 1}-{command}.log")
        started.append(tahu)
        begin = time.monotonic()
        tahu.read_events("connect", START_TIMEOUT)
        START_TIMES.append(time.monotonic() - begin)
        return tahu

    yield start
    for tahu in started:
        tahu.stop()
        # pytest shows this only for a failed test.
        print(f"--- {tahu.log.name}\n{tahu.log.read_text(encoding='utf-8')}")


def errors(host: Host) -> list[str]:
    return [
        f"{item.message.topic}: {v.code}: {v.detail}"
        for item in host.observations
        for v in item.violations
        if v.severity is Severity.ERROR
    ]


def is_type(message_type: MessageType):
    def match(item: Observation) -> bool:
        return item.topic is not None and item.topic.message_type is message_type

    return match


# -- payload codec ----------------------------------------------------------------------


def test_tahu_reads_simulated_birth_properties(jar: Path, tmp_path: Path) -> None:
    messages = record(load_scenario(ROOT / "scenarios/birth-properties.yaml"))
    paths = [tmp_path / f"birth-{i}.bin" for i in (0, 1)]
    for path, message in zip(paths, messages[:2], strict=True):
        path.write_bytes(message.payload)
    result = subprocess.run(
        java("decode", *map(str, paths), mounts=(tmp_path,)),
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    assert [json.loads(line)["payload"] for line in result.stdout.splitlines()] == [
        payload_to_json(decode(message.payload)) for message in messages[:2]
    ]


def test_tahu_decodes_golden_payloads_like_spbcheck(jar: Path) -> None:
    files = sorted(GOLDEN.glob("*.bin"))
    result = subprocess.run(
        java("decode", *map(str, files)), capture_output=True, text=True, check=True, timeout=120
    )
    lines = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(lines) == len(files)
    for line in lines:
        name = line["file"]
        if name.startswith("invalid_"):
            if name in TAHU_ACCEPTS_INVALID:
                assert "payload" in line, name
            else:
                assert "error" in line or "dropped_metrics" in line, name
            continue
        if name in TAHU_CANNOT_READ:
            assert line.get("dropped_metrics") == 1, name
            continue
        expected = json.loads((GOLDEN / name.replace(".bin", ".json")).read_text(encoding="utf-8"))
        for metric in expected["metrics"]:
            if metric.get("name") in TAHU_DECODES_DIFFERENTLY.get(name, {}):
                metric["value"] = TAHU_DECODES_DIFFERENTLY[name][metric["name"]]
        assert "dropped_metrics" not in line, name
        assert line.get("payload") == expected, name


def test_spbcheck_decodes_tahu_encoded_golden_payloads(jar: Path, tmp_path: Path) -> None:
    result = subprocess.run(
        java("encode", str(GOLDEN), str(tmp_path), mounts=(tmp_path,)),
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    failed = {line.split(":")[0] for line in result.stdout.splitlines()}
    assert failed == TAHU_CANNOT_READ, result.stdout
    encoded = sorted(tmp_path.glob("*.bin"))
    assert len(encoded) == len(list(GOLDEN.glob("[!i]*.json"))) - len(TAHU_CANNOT_READ)
    field_differences: dict[str, list[str]] = {}
    for path in encoded:
        expected = json.loads(
            (GOLDEN / path.name.replace(".bin", ".json")).read_text(encoding="utf-8")
        )
        data = path.read_bytes()
        assert payload_to_json(decode(data)) == expected, path.name
        their_fields, our_fields = wire_fields(data), wire_fields((GOLDEN / path.name).read_bytes())
        if their_fields != our_fields:
            field_differences[path.name] = [f for f in their_fields if f not in our_fields]
    # Tahu Java writes UInt32 in long_value; the spec and spbcheck use int_value.
    assert field_differences == {
        "scalar_uint32_max.bin": [":7:long_value"],
        "properties_types.bin": ["uint32:7:long_value"],
    }


# -- live sessions ----------------------------------------------------------------------


def test_tahu_edge_node_session_is_clean_for_spbcheck_host(
    jar: Path, broker: Broker, spawn: Spawn
) -> None:
    name = group()
    host = Host(broker, host_id=f"h-{name}", groups=(name,))
    host.start()
    try:
        env = {
            "SPB_URL": tahu_url(broker),
            "SPB_GROUP": name,
            "SPB_NODE": "E1",
            # Tahu's EdgeClient reuses aliases across devices with equal
            # metric names, so DDATA from D1 would carry D2's aliases. One device avoids it.
            "SPB_DEVICES": "D1",
            "SPB_PRIMARY_HOST": f"h-{name}",
            "SPB_RUN_SECONDS": "8",
            "SPB_PERIOD_MS": "300",
        }
        spawn("edge", env)
        host.wait_for(is_type(MessageType.DDATA), timeout=30)
        # Ask Tahu for a rebirth the way a Primary Host does; it must restart its seq at 0.
        host.send(f"spBv1.0/{name}/NCMD/E1", rebirth_command(int(time.time() * 1000)))
        node = host.tracker.node(name, "E1")
        host.wait_for(lambda _item: node.births == 2, timeout=15)
        host.wait_for(is_type(MessageType.NDEATH), timeout=30)
        assert errors(host) == []
        types = {item.topic.message_type for item in host.observations if item.topic}
        assert {
            MessageType.DBIRTH,
            MessageType.NDATA,
            MessageType.DDATA,
            MessageType.DDEATH,
        } <= types
        assert not node.online
    finally:
        host.stop()


def test_tahu_edge_node_waits_for_primary_host_state(
    jar: Path, broker: Broker, spawn: Spawn
) -> None:
    name = group()
    host_id = f"h-{name}"
    sniffer = Host(broker, groups=(name,))
    sniffer.start()
    try:
        env = {
            "SPB_URL": tahu_url(broker),
            "SPB_GROUP": name,
            "SPB_PRIMARY_HOST": host_id,
            "SPB_RUN_SECONDS": "12",
        }
        spawn("edge", env)
        time.sleep(4)
        assert not any(is_type(MessageType.NBIRTH)(item) for item in sniffer.observations)
        primary = Host(broker, host_id=host_id, groups=(name,))
        primary.start()
        try:
            sniffer.wait_for(is_type(MessageType.NBIRTH), timeout=15)
        finally:
            primary.stop()
    finally:
        sniffer.stop()


def tahu_host(
    broker: Broker,
    name: str,
    spawn: Spawn,
    run_seconds: int = 25,
    writes: list[dict[str, object]] | None = None,
) -> Tahu:
    """`writes` are commands the Tahu Host sends after starting (see Host.java)."""
    env = {
        "SPB_URL": tahu_url(broker),
        "SPB_GROUP": name,
        "SPB_HOST_ID": f"tahu-{name}",
        "SPB_RUN_SECONDS": str(run_seconds),
    }
    if writes:
        env["SPB_WRITES"] = json.dumps(writes)
    process = spawn("host", env)
    process.read_events("started", timeout=15)  # 1.5 s after it connected
    return process


def test_tahu_alias_bug_with_two_devices_is_still_detected(
    jar: Path, broker: Broker, spawn: Spawn
) -> None:
    """Keeps Tahu's cross-device alias bug visible: if Tahu fixes it, this test fails."""
    name = group()
    host = Host(broker, host_id=f"h-{name}", groups=(name,))
    host.start()
    try:
        env = {
            "SPB_URL": tahu_url(broker),
            "SPB_GROUP": name,
            "SPB_DEVICES": "D1,D2",
            "SPB_PRIMARY_HOST": f"h-{name}",
            "SPB_RUN_SECONDS": "4",
            "SPB_PERIOD_MS": "300",
        }
        spawn("edge", env)
        bad = host.wait_for(
            lambda item: any(v.code == "metric-unknown" for v in item.violations), 30
        )
        assert bad.topic is not None
        assert bad.topic.device == "D1"
    finally:
        host.stop()


def test_tahu_host_accepts_spbcheck_node_session(jar: Path, broker: Broker, spawn: Spawn) -> None:
    name = group()
    process = tahu_host(broker, name, spawn)
    sniffer = Host(broker, groups=(name,))
    sniffer.start()
    scenario = Scenario.model_validate(
        {
            "group": name,
            "node": "n1",
            "primary_host_id": f"tahu-{name}",
            "node_metrics": [{"name": "Firmware", "datatype": "String", "value": "1.0"}],
            "devices": [
                {
                    "id": "d1",
                    "metrics": [
                        {"name": "Voltage", "datatype": "Float", "value": 230.0},
                        {"name": "Energy", "datatype": "UInt64", "value": 18446744073709551615},
                        {"name": "Closed", "datatype": "Boolean", "value": None},
                    ],
                }
            ],
            # Tahu's Host can decode DATA before it has processed the birth, so pause.
            "steps": [
                {"action": "sleep", "seconds": 1},
                {"action": "data", "device": "d1", "values": {"Voltage": 231.5, "Closed": True}},
                {"action": "data", "values": {"Firmware": "1.1"}},
                {"action": "sleep", "seconds": 1},
            ],
        }
    )
    simulator = NodeSimulator(broker, scenario)
    try:
        simulator.run()
        events = process.read_events("ndata", timeout=20)
        kinds = [event["event"] for event in events]
        assert kinds[kinds.index("nbirth") :] == ["nbirth", "dbirth", "ddata", "ndata"]
        ddata = next(event for event in events if event["event"] == "ddata")
        assert ddata["payload"]["metrics"][0]["value"] == 231.5  # type: ignore[index]
        time.sleep(6)  # longer than Tahu's 5 s seq-reorder window
        assert not any(is_type(MessageType.NCMD)(item) for item in sniffer.observations)
    finally:
        simulator.disconnect()
        sniffer.stop()


def test_tahu_host_writes_reach_the_spbcheck_node(jar: Path, broker: Broker, spawn: Spawn) -> None:
    """Tahu's Host sends a DCMD by alias through its own command API, which strips the
    datatype; node-sim applies it and answers with DDATA, and spbcheck finds nothing wrong."""
    name = group()
    write: dict[str, object] = {
        "after_ms": 3000,  # node-sim connects and births meanwhile
        "topic": f"spBv1.0/{name}/DCMD/n1/d1",
        "payload": {
            "timestamp": time.time_ns() // 1_000_000 + 3000,
            "metrics": [
                {
                    "alias": 7,
                    "datatype": "INT32",
                    "value": -12,
                    "properties": {"requestId": "write-1"},
                }
            ],
        },
    }
    process = tahu_host(broker, name, spawn, writes=[write])
    sniffer = Host(broker, groups=(name,))
    sniffer.start()
    scenario = Scenario.model_validate(
        {
            "group": name,
            "node": "n1",
            "primary_host_id": f"tahu-{name}",
            "devices": [
                {
                    "id": "d1",
                    "metrics": [
                        {
                            "name": "Setpoint",
                            "datatype": "Int32",
                            "value": 1,
                            "alias": 7,
                            "writable": True,
                        }
                    ],
                }
            ],
        }
    )
    simulator = NodeSimulator(broker, scenario)
    try:
        simulator.connect()
        process.read_events("command", timeout=20)
        answer = sniffer.wait_for(is_type(MessageType.DDATA), timeout=10)
        assert answer.payload is not None
        assert [m.value for m in answer.payload.metrics] == [-12]
        assert answer.payload.metrics[0].properties == {"requestId": "write-1"}
        command = next(i for i in sniffer.observations if is_type(MessageType.DCMD)(i))
        assert command.payload is not None
        assert not command.payload.metrics[0].datatype_on_wire
        assert command.payload.metrics[0].properties == {"requestId": "write-1"}
        assert errors(sniffer) == []
    finally:
        simulator.disconnect()
        sniffer.stop()


def test_tahu_host_and_spbcheck_host_both_request_rebirth_on_seq_gap(
    jar: Path, broker: Broker, spawn: Spawn
) -> None:
    name = group()
    tahu_host(broker, name, spawn)
    sniffer = Host(broker, groups=(name,))
    sniffer.start()
    scenario = Scenario.model_validate(
        {
            "group": name,
            "node": "n1",
            "primary_host_id": f"tahu-{name}",
            "devices": [
                {"id": "d1", "metrics": [{"name": "T", "datatype": "Float", "value": 1.0}]}
            ],
            "steps": [
                {"action": "sleep", "seconds": 1},
                {"action": "data", "device": "d1", "values": {"T": 2.0}},
                {"action": "seq_skip"},
                {"action": "data", "device": "d1", "values": {"T": 3.0}},
            ],
        }
    )
    simulator = NodeSimulator(broker, scenario)
    try:
        simulator.run()
        gap = sniffer.wait_for(lambda item: any(v.code == "seq-gap" for v in item.violations))
        assert gap.request_rebirth == (name, "n1")
        # The sniffer only records; this NCMD comes from Tahu (after its 5 s reorder window).
        command = sniffer.wait_for(is_type(MessageType.NCMD), timeout=15)
        assert command.payload is not None
        assert command.payload.metrics[0].name == "Node Control/Rebirth"
        assert command.payload.metrics[0].value is True
    finally:
        simulator.disconnect()
        sniffer.stop()


def test_tahu_host_reaction_to_the_fault_scenarios(jar: Path, broker: Broker, spawn: Spawn) -> None:
    """Each fault scenario runs as its own Edge Node against one Tahu Host. Tahu reports a
    broken session with a rebirth request; other faulty DATA it passes on or drops."""
    name = group()
    process = tahu_host(broker, name, spawn, run_seconds=60)
    sniffer = Host(broker, groups=(name,))
    sniffer.start()
    simulators: list[NodeSimulator] = []
    try:
        for path in sorted(FAULTS.glob("faults-*.yaml")):
            plan = load_scenario(path)
            plan = plan.model_copy(
                update={
                    "group": name,
                    "node": path.stem.removeprefix("faults-"),
                    "primary_host_id": f"tahu-{name}",
                    # Tahu's Host can decode DATA before it has processed the birth.
                    "steps": [SleepStep(action="sleep", seconds=1), *plan.steps],
                }
            )
            simulators.append(NodeSimulator(broker, plan))
            simulators[-1].run()
        time.sleep(6)  # longer than Tahu's 5 s seq-reorder window
        asked = {
            item.topic.node
            for item in sniffer.observations
            if item.topic is not None and item.topic.message_type is MessageType.NCMD
        }
        process.terminate()
        events = process.wait(timeout=30)
        delivered = {str(e["descriptor"]).split("/")[1] for e in events if e["event"] == "ddata"}
        assert asked == TAHU_HOST_FAULT_REBIRTH
        assert delivered & FAULTY_DATA == TAHU_HOST_ACCEPTS_FAULTY_DATA
    finally:
        for simulator in simulators:
            simulator.disconnect()
        sniffer.stop()
        retained = {item.message.topic for item in sniffer.observations if item.message.retain}
        cleaner = Connection(broker)
        cleaner.connect()
        for topic in retained:
            cleaner.publish(topic, b"", retain=True)
        cleaner.close()


# -- connection level through the MQTT tap -------------------------------------------


def tap_findings(tap: Tap) -> list[str]:
    return [
        f"{finding.client_id}: {v.code} ({v.severity.value}): {v.detail}"
        for finding in tap.findings
        for v in finding.violations
    ]


def test_tahu_edge_node_connection_through_the_tap(jar: Path, broker: Broker, spawn: Spawn) -> None:
    name = group()
    with Tap(broker.host, broker.port) as tap:
        via = Broker(tap.url)
        host = Host(via, host_id=f"h-{name}", groups=(name,))
        host.start()
        try:
            env = {
                "SPB_URL": tahu_url(via),
                "SPB_GROUP": name,
                "SPB_NODE": "E1",
                "SPB_DEVICES": "D1",
                "SPB_PRIMARY_HOST": f"h-{name}",
                "SPB_RUN_SECONDS": "6",
                "SPB_PERIOD_MS": "300",
            }
            spawn("edge", env)
            host.wait_for(is_type(MessageType.NDEATH), timeout=40)
            tap.wait_for(lambda t: len(t.checker.connections) == 1, timeout=20)
        finally:
            host.stop()
        tap.wait_for(lambda t: not t.checker.connections, timeout=10)
        # The tap judged both Tahu's Edge Node and our Host, and both had a Will.
        assert {(r, d, w) for _, r, d, w in tap.checker.history} == {
            (Role.HOST, f"h-{name}", True),
            (Role.EDGE, f"{name}/E1", True),
        }
        assert tap_findings(tap) == TAHU_EDGE_TAP_FINDINGS


def test_tahu_host_connection_through_the_tap(jar: Path, broker: Broker, spawn: Spawn) -> None:
    name = group()
    with Tap(broker.host, broker.port) as tap:
        process = tahu_host(Broker(tap.url), name, spawn)
        process.terminate()
        process.wait(timeout=30)
        tap.wait_for(lambda t: not t.checker.connections, timeout=10)
        assert [(r, d, w) for _, r, d, w in tap.checker.history] == [
            (Role.HOST, f"tahu-{name}", True)
        ]
        assert tap_findings(tap) == TAHU_HOST_TAP_FINDINGS


def test_tahu_host_clean_stop_through_the_tap(jar: Path, broker: Broker, spawn: Spawn) -> None:
    name = group()
    with Tap(broker.host, broker.port) as tap:
        process = tahu_host(Broker(tap.url), name, spawn, run_seconds=3)
        process.read_events("stopped", timeout=30)
        process.wait(timeout=30)
        tap.wait_for(lambda t: not t.checker.connections, timeout=10)
        codes = [v.code for finding in tap.findings for v in finding.violations]
        assert codes == TAHU_HOST_CLEAN_STOP_TAP_FINDINGS, tap_findings(tap)


# -- behaviour probes against Tahu ---------------------------------------------------

#: Tahu Host 1.0.21: SequenceReorderManager is built with a 5000 ms timeout.
TAHU_REORDER_TIMEOUT = 5.0


def tahu_edge(
    broker: Broker, name: str, host_id: str, spawn: Spawn, seconds: int
) -> Callable[[], None]:
    env = {
        "SPB_URL": tahu_url(broker),
        "SPB_GROUP": name,
        "SPB_NODE": "E1",
        "SPB_DEVICES": "D1",
        "SPB_PRIMARY_HOST": host_id,
        "SPB_RUN_SECONDS": str(seconds),
        "SPB_PERIOD_MS": "300",
    }

    def start() -> None:
        spawn("edge", env)

    return start


def test_probe_tahu_edge_waits_for_a_valid_primary_host(
    jar: Path, broker: Broker, spawn: Spawn
) -> None:
    name = group()
    start = tahu_edge(broker, name, f"h-{name}", spawn, seconds=25)
    result = probe_primary_host_wait(broker, name, f"h-{name}", start, settle=3.0)
    assert result.codes == TAHU_EDGE_PROBE_FINDINGS["primary-host-wait"], result.violations
    assert "NBIRTH only after a valid online STATE" in result.notes


def test_tahu_broker_walk(
    jar: Path, broker: Broker, restartable_broker: RestartableBroker, spawn: Spawn
) -> None:
    name = group()
    host_id = f"h-{name}"
    topic = f"spBv1.0/STATE/{host_id}"
    second = restartable_broker.broker
    a, b = Connection(broker), Connection(second)

    def births(tap: Tap, count: int = 1) -> None:
        tap.wait_for(
            lambda t: (
                sum(
                    r.get("topic") == f"spBv1.0/{name}/DBIRTH/E1/D1" and r.get("from") == "client"
                    for r in t.records
                )
                >= count
            ),
            timeout=20,
        )

    def state(connection: Connection, online: bool) -> None:
        connection.publish(
            topic, state_payload(online, time.time_ns() // 1_000_000), qos=1, retain=True
        )

    with Tap(broker.host, broker.port) as first, Tap(second.host, second.port) as backup:
        a.connect()
        b.connect()
        try:
            state(a, True)
            state(b, True)
            spawn(
                "edge",
                {
                    "SPB_URL": f"tcp://127.0.0.1:{first.port},tcp://127.0.0.1:{backup.port}",
                    "SPB_GROUP": name,
                    "SPB_NODE": "E1",
                    "SPB_PRIMARY_HOST": host_id,
                    "SPB_RUN_SECONDS": "70",
                },
            )
            births(first)
            state(a, False)
            # Tahu compares B's retained STATE with A's newer offline timestamp (F14).
            backup.wait_for(lambda t: any(r.get("online") is True for r in t.records), timeout=20)
            with pytest.raises(TimeoutError):
                backup.wait_for(
                    lambda t: any(r.get("topic") == f"spBv1.0/{name}/NBIRTH/E1" for r in t.records),
                    timeout=1,
                )
            state(b, True)
            births(backup)
            state(b, False)
            state(a, True)
            births(first, 2)
            result = check_broker_walk([first.records, backup.records], name, "E1", host_id)
            assert result.ok, (result.violations, first.records, backup.records)
        finally:
            for connection in (a, b):
                connection.publish(topic, b"", qos=1, retain=True)
                connection.close()


def test_probe_tahu_edge_follows_its_primary_host_offline(
    jar: Path, broker: Broker, spawn: Spawn
) -> None:
    name = group()
    sniffer = Host(broker, groups=(name,))
    sniffer.start()
    try:
        with Tap(broker.host, broker.port) as tap:
            start = tahu_edge(Broker(tap.url), name, f"h-{name}", spawn, seconds=40)
            result = probe_primary_host_offline(broker, name, "E1", f"h-{name}", start, timeout=20)
    finally:
        sniffer.stop()
    assert result.codes == TAHU_EDGE_PROBE_FINDINGS["primary-host-offline"], result.violations
    assert "NDEATH on offline STATE and a new session when it returned" in result.notes
    # docs/tahu.md F8: while its host is offline Tahu connects once more without a birth;
    # every CONNECT still takes the next bdSeq, and a Host follows it through that Will.
    wills = [r["will"]["bdseq"] for r in tap.records if r.get("type") == "CONNECT"]
    assert len(wills) >= 3
    assert wills == list(range(len(wills)))
    assert set(tap.codes()) == {"edge-never-born"}
    session_codes = [
        v.code
        for item in sniffer.observations
        for v in item.violations
        if v.code.startswith(("bdseq", "ndeath"))
    ]
    assert session_codes == []


def test_probe_tahu_edge_rebirth(jar: Path, broker: Broker, spawn: Spawn) -> None:
    name = group()
    host = Host(broker, host_id=f"h-{name}", groups=(name,))
    host.start()
    try:
        tahu_edge(broker, name, f"h-{name}", spawn, seconds=20)()
        host.wait_for(is_type(MessageType.DDATA), timeout=30)
        result = probe_rebirth(broker, name, "E1", ("D1",))
        assert result.codes == TAHU_EDGE_PROBE_FINDINGS["rebirth"], result.violations
    finally:
        host.stop()


def test_probe_tahu_host_republishes_state(jar: Path, broker: Broker, spawn: Spawn) -> None:
    name = group()
    tahu_host(broker, name, spawn)
    result = probe_host_state_republish(broker, f"tahu-{name}")
    assert result.codes == TAHU_HOST_PROBE_FINDINGS["host-state-republish"], result.violations
    assert "online STATE republished with the Will timestamp" in result.notes


def test_probe_tahu_host_reorder_timeout(jar: Path, broker: Broker, spawn: Spawn) -> None:
    name = group()
    tahu_host(broker, name, spawn)
    result = probe_host_seq_gap(broker, name, TAHU_REORDER_TIMEOUT)
    assert result.codes == TAHU_HOST_PROBE_FINDINGS["host-seq-gap"], result.violations
    assert any(note.startswith("rebirth after") for note in result.notes)


def test_tahu_accepts_every_limit_case(jar: Path) -> None:
    """The limit cases are valid Sparkplug: only decode limits reject them."""
    files = sorted((GOLDEN / "limits").glob("*.bin"))
    result = subprocess.run(
        java("decode", *map(str, files)), capture_output=True, text=True, check=True, timeout=120
    )
    lines = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(lines) == len(files)
    for line in lines:
        assert "payload" in line, line.get("error")
        assert "dropped_metrics" not in line, line["file"]
        ours = payload_to_json(decode((GOLDEN / "limits" / line["file"]).read_bytes()))
        assert line["payload"] == ours, line["file"]


def test_tahu_decodes_write_commands_with_the_birth_types(jar: Path) -> None:
    """Writes carry no datatype: Tahu, given the birth's types, reads them like spbcheck."""
    commands = GOLDEN / "commands"
    files = sorted(commands.glob("*.bin"))
    datatypes = str(commands / "datatypes.json")
    result = subprocess.run(
        java("decode", "--datatypes", datatypes, *map(str, files)),
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    lines = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(lines) == len(files) == len(command_cases())
    for line in lines:
        assert "dropped_metrics" not in line, line
        expected = json.loads((commands / line["file"].replace(".bin", ".json")).read_text())
        assert line.get("payload") == expected, line


def test_tahu_reads_every_value_spbcheck_marks_unsupported(jar: Path) -> None:
    """The unsupported cases are valid Sparkplug: Tahu reads every value of them."""
    files = sorted((GOLDEN / "unsupported").glob("*.bin"))
    result = subprocess.run(
        java("decode", *map(str, files)), capture_output=True, text=True, check=True, timeout=120
    )
    lines = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(lines) == len(files)
    for line in lines:
        assert "payload" in line, line
        assert "dropped_metrics" not in line, line
        theirs = line["payload"]["metrics"]
        ours = payload_to_json(decode((GOLDEN / "unsupported" / line["file"]).read_bytes()))
        assert [(m["name"], m["datatype"]) for m in theirs] == [
            (m["name"], m["datatype"]) for m in ours["metrics"]
        ]
        assert all(
            "value" in t
            for t, m in zip(theirs, ours["metrics"], strict=True)
            if m.get("unsupported")
        )


# -- broker restart ----------------------------------------------------------------------


def test_tahu_edge_node_and_spbcheck_host_both_survive_a_broker_restart(
    jar: Path, restartable_broker: RestartableBroker, spawn: Spawn
) -> None:
    """Tahu's Edge Node reconnects with the next bdSeq and waits for the Primary Host's
    new online STATE: the spbcheck Host must republish it, and must not blame the node
    for what happened while both were away."""
    broker = restartable_broker.broker
    name = group()
    host = Host(broker, host_id=f"h-{name}", groups=(name,))
    host.start()
    try:
        env = {
            "SPB_URL": tahu_url(broker),
            "SPB_GROUP": name,
            "SPB_NODE": "E1",
            "SPB_DEVICES": "D1",
            "SPB_PRIMARY_HOST": f"h-{name}",
            "SPB_RUN_SECONDS": "45",
            "SPB_PERIOD_MS": "300",
        }
        spawn("edge", env)
        node = host.tracker.node(name, "E1")
        host.wait_for(is_type(MessageType.DDATA), timeout=30)
        before = node.bdseq
        restartable_broker.restart()
        host.wait_for(
            lambda item: is_type(MessageType.DDATA)(item) and node.online and node.bdseq != before,
            timeout=60,
        )
        assert errors(host) == []
    finally:
        host.stop()


def test_tahu_host_follows_the_spbcheck_node_through_a_broker_restart(
    jar: Path, restartable_broker: RestartableBroker, spawn: Spawn
) -> None:
    """The spbcheck node waits for the Tahu Host's STATE again after the restart, and the
    Tahu Host accepts its new session (next bdSeq, new births) without asking for more."""
    broker = restartable_broker.broker
    name = group()
    process = tahu_host(broker, name, spawn, run_seconds=60)
    sniffer = Host(broker, groups=(name,))
    sniffer.start()
    scenario = streaming_meter(name, 120, f"tahu-{name}", node="n1")
    simulator = NodeSimulator(broker, scenario)
    runner = threading.Thread(target=simulator.run, daemon=True)
    try:
        runner.start()
        process.read_events("ddata", timeout=30)
        restartable_broker.restart()
        events = process.read_events("nbirth", timeout=60)
        events += process.read_events("ddata", timeout=30)
        assert simulator.bdseq == 1
        node = sniffer.tracker.node(name, "n1")
        sniffer.wait_for(lambda _item: node.online and node.bdseq == 1, timeout=30)
        # No rebirth request: the Host had nothing to complain about in the new session.
        assert not any(t.message_type is MessageType.NCMD for t, _ in simulator.commands)
    finally:
        simulator.disconnect()
        runner.join(timeout=30)
        sniffer.stop()
