"""Shared fixtures. Broker tests start a pinned Mosquitto container on a free port."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator

import pytest

from spbcheck.codec import decode
from spbcheck.mqtt import Broker
from spbcheck.proto import sparkplug_b_pb2 as pb
from spbcheck.scenario import Scenario

MOSQUITTO_IMAGE = (
    "eclipse-mosquitto:2.0.22"
    "@sha256:199ea8ef2e35ec2b1b37e59cfd1dbae538ed4dfa4a2251a121a52215a6248a21"
)


@pytest.fixture
def nested_template() -> Scenario:
    speed = {"name": "speed", "datatype": "INT32", "value": 1, "timestamp": 1700000000000}
    power = {**speed, "name": "power", "value": 2}
    drive = {"is_definition": False, "template_ref": "Drive", "metrics": [speed, power]}
    field = {"name": "drive", "datatype": "TEMPLATE", "value": drive, "timestamp": 1700000000000}
    pump = {"is_definition": False, "template_ref": "Pump", "metrics": [field]}
    update = {**drive, "metrics": [{**speed, "value": 3}]}
    return Scenario.model_validate(
        {
            "group": "G",
            "node": "N",
            "node_metrics": [
                {
                    "name": "Drive",
                    "datatype": "TEMPLATE",
                    "value": {"is_definition": True, "metrics": [speed, power]},
                },
                {
                    "name": "Pump",
                    "datatype": "TEMPLATE",
                    "value": {"is_definition": True, "metrics": [field]},
                },
                {"name": "sample", "datatype": "TEMPLATE", "value": pump},
            ],
            "steps": [
                {
                    "action": "data",
                    "values": {"sample": {**pump, "metrics": [{**field, "value": update}]}},
                },
                {"action": "rebirth"},
            ],
        }
    )


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _mosquitto() -> tuple[str, Broker]:
    """Start a pinned Mosquitto container on a free port: (container id, broker)."""
    if shutil.which("docker") is None:
        if os.environ.get("CI"):
            pytest.fail("broker tests need Docker in CI")
        pytest.skip("Docker is not available")
    port = _free_port()
    config = "listener 1883 0.0.0.0\\nallow_anonymous true\\n"
    container = subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "-p",
            f"127.0.0.1:{port}:1883",
            MOSQUITTO_IMAGE,
            "sh",
            "-c",
            f"printf '{config}' > /tmp/m.conf && exec mosquitto -c /tmp/m.conf",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    broker = Broker(f"mqtt://127.0.0.1:{port}")
    try:
        _wait_until_reachable(broker)
    except OSError:
        subprocess.run(["docker", "rm", "-f", container], check=False, capture_output=True)
        raise
    return container, broker


def _wait_until_reachable(broker: Broker, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            with socket.create_connection((broker.host, broker.port), timeout=1):
                return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)


@pytest.fixture(scope="session")
def broker() -> Iterator[Broker]:
    """A private broker. Set SPBCHECK_TEST_BROKER=mqtt://host:port to use an existing one."""
    existing = os.environ.get("SPBCHECK_TEST_BROKER")
    if existing:
        yield Broker(existing)
        return
    container, broker = _mosquitto()
    try:
        yield broker
    finally:
        subprocess.run(["docker", "rm", "-f", container], check=False, capture_output=True)


class RestartableBroker:
    """A broker of the test's own that it can restart (same port, nothing retained)."""

    def __init__(self, container: str, broker: Broker) -> None:
        self.container = container
        self.broker = broker

    def restart(self) -> None:
        subprocess.run(
            ["docker", "restart", "-t", "0", self.container], check=True, capture_output=True
        )
        _wait_until_reachable(self.broker)


@pytest.fixture
def restartable_broker() -> Iterator[RestartableBroker]:
    container, broker = _mosquitto()
    try:
        yield RestartableBroker(container, broker)
    finally:
        subprocess.run(["docker", "rm", "-f", container], check=False, capture_output=True)


def streaming_meter(
    group: str, count: int, primary_host_id: str | None = None, node: str = "n"
) -> Scenario:
    """A node whose device d1 publishes Voltage 200, 201, ... every 0.25 s, `count` times."""
    steps: list[dict[str, object]] = []
    for i in range(count):
        data: dict[str, object] = {
            "action": "data",
            "device": "d1",
            "values": {"Voltage": 200.0 + i},
        }
        pause: dict[str, object] = {"action": "sleep", "seconds": 0.25}
        steps += [data, pause]
    return Scenario.model_validate(
        {
            "group": group,
            "node": node,
            "primary_host_id": primary_host_id,
            "devices": [
                {"id": "d1", "metrics": [{"name": "Voltage", "datatype": "Float", "value": 1.0}]}
            ],
            "steps": steps,
        }
    )


def wire_fields(data: bytes) -> list[str]:
    """Where a valid payload puts each value: `:<datatype>:<field>` per metric, then
    `<path>:<type>:<field>` per property, nested ones too, in path order."""
    message = pb.Payload()
    message.ParseFromString(data)
    result: list[str] = []
    for metric, decoded in zip(message.metrics, decode(data).metrics, strict=True):
        result.append(f":{metric.datatype}:{metric.WhichOneof('value')}")
        wire = sorted(decoded.property_wire, key=lambda entry: entry[0])
        result += [f"{path}:{kind}:{field}" for path, kind, field in wire]
    return result
