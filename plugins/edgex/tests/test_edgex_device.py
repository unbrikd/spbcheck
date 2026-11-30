"""The emulated EdgeX device: registration, the device service API, and its bus events."""

from __future__ import annotations

import base64
import io
import json
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, ClassVar
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest
from spbcheck_edgex import device as module
from spbcheck_edgex.device import EdgexDevice, EdgexError, Resource, parse_resource, valid_value
from typer.testing import CliRunner

from spbcheck.cli import app
from spbcheck.mqtt import Broker


class Bus:
    """Stands in for the EdgeX bus connection and keeps what is published."""

    made: ClassVar[list[Bus]] = []

    def __init__(self, broker: Broker, client_id: str | None = None, mqtt5: bool = False) -> None:
        self.published: list[tuple[str, bytes]] = []
        self.closed = False
        Bus.made.append(self)

    def connect(self) -> None:
        pass

    def publish(
        self, topic: str, payload: bytes, qos: int = 0, retain: bool = False, wait: bool = True
    ) -> None:
        self.published.append((topic, payload))

    def close(self, force: bool = False) -> None:
        self.closed = True


class Metadata:
    """A Core Metadata that accepts every add (207, one 201 per item) and every delete."""

    def __init__(self, status: int = 201) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self, method: str) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                owner.requests.append((method, self.path, body))
                answer: Any = [{"apiVersion": "v3", "statusCode": status}] if body else {}
                data = json.dumps(answer).encode()
                self.send_response(207 if body else 200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self) -> None:
                self._answer("POST")

            def do_DELETE(self) -> None:
                self._answer("DELETE")

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture(autouse=True)
def bus(monkeypatch: pytest.MonkeyPatch) -> None:
    Bus.made = []
    monkeypatch.setattr(module, "Connection", Bus)


@pytest.fixture
def metadata() -> Iterator[Metadata]:
    server = Metadata()
    yield server
    server.close()


def resources() -> list[Resource]:
    return [
        parse_resource("Value:Int32=42"),
        parse_resource("Setpoint:Int32:RW=0"),
        parse_resource("Ratio:Float64:RW=0.5"),
    ]


def started(metadata: Metadata, **options: Any) -> tuple[EdgexDevice, io.StringIO]:
    sink = io.StringIO()
    emulated = EdgexDevice(
        service="svc",
        profile="prof",
        device="dev 1",
        resources=resources(),
        metadata=metadata.url,
        bus=Broker(),
        sink=sink,
        **options,
    )
    emulated.start()
    return emulated, sink


def call(emulated: EdgexDevice, method: str, path: str, body: Any = None) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    request = Request(f"http://127.0.0.1:{emulated.port}{path}", data=data, method=method)
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def events(emulated: EdgexDevice) -> list[tuple[str, dict[str, Any]]]:
    """The published events: topic and the event inside the envelope's base64 payload."""
    (bus,) = Bus.made
    out: list[tuple[str, dict[str, Any]]] = []
    for topic, message in bus.published:
        envelope = json.loads(message)
        assert envelope["contentType"] == "application/json"
        out.append((topic, json.loads(base64.b64decode(envelope["payload"]))["event"]))
    return out


def test_it_registers_and_removes_its_service_profile_and_device(metadata: Metadata) -> None:
    emulated, _ = started(metadata, advertise="http://gateway:19030")
    (service, profile, device) = metadata.requests
    assert service[:2] == ("POST", "/api/v3/deviceservice")
    assert service[2][0]["service"]["baseAddress"] == "http://gateway:19030"
    resources = profile[2][0]["profile"]["deviceResources"]
    assert [(r["name"], r["properties"]["readWrite"]) for r in resources] == [
        ("Value", "R"),
        ("Setpoint", "RW"),
        ("Ratio", "RW"),
    ]
    assert device[1] == "/api/v3/device?bypassValidation=true"
    assert device[2][0]["device"]["serviceName"] == "svc"
    emulated.stop()
    assert [r[:2] for r in metadata.requests[3:]] == [
        ("DELETE", "/api/v3/device/name/dev%201"),
        ("DELETE", "/api/v3/deviceprofile/name/prof"),
        ("DELETE", "/api/v3/deviceservice/name/svc"),
    ]
    assert Bus.made[0].closed


def test_a_refused_registration_is_an_error() -> None:
    refusing = Metadata(status=409)
    try:
        emulated = EdgexDevice(
            service="svc",
            profile="prof",
            device="dev",
            resources=resources(),
            metadata=refusing.url,
            bus=Broker(),
        )
        with pytest.raises(EdgexError, match="statusCode': 409"):
            emulated.start()
        emulated.stop()
    finally:
        refusing.close()
    with pytest.raises(EdgexError, match="POST /deviceservice"):
        EdgexDevice(
            service="svc",
            profile="prof",
            device="dev",
            resources=[],
            metadata="http://127.0.0.1:1",
            bus=Broker(),
        ).start()


def test_get_answers_the_value_and_pushes_an_event_when_asked(metadata: Metadata) -> None:
    emulated, _ = started(metadata)
    try:
        assert call(emulated, "GET", "/api/v3/ping")[0] == 200
        status, answer = call(emulated, "GET", "/api/v3/device/name/dev%201/Value")
        assert status == 200
        assert answer["event"]["readings"][0]["value"] == "42"
        assert events(emulated) == []
        status, answer = call(
            emulated,
            "GET",
            "/api/v3/device/name/dev%201/Ratio?ds-pushevent=true&ds-returnevent=false",
        )
        assert (status, "event" in answer) == (200, False)
        ((topic, event),) = events(emulated)
        assert topic == "edgex/events/device/svc/prof/dev 1/Ratio"
        reading = event["readings"][0]
        assert (reading["resourceName"], reading["valueType"], reading["value"]) == (
            "Ratio",
            "Float64",
            "0.5",
        )
        assert call(emulated, "GET", "/api/v3/device/name/other/Value")[0] == 404
        assert call(emulated, "GET", "/api/v3/device/name/dev%201/Nope")[0] == 404
        assert call(emulated, "GET", "/api/v3/other")[0] == 404
    finally:
        emulated.stop()


def test_a_write_is_stored_and_reported_as_the_device_own_reading(metadata: Metadata) -> None:
    emulated, sink = started(metadata)
    try:
        before = time.time_ns()
        path = "/api/v3/device/name/dev%201/Setpoint"
        assert call(emulated, "PUT", path, {"Setpoint": "7"}) == (
            200,
            {"apiVersion": "v3", "statusCode": 200},
        )
        ((_, event),) = events(emulated)
        assert event["readings"][0]["value"] == "7"
        assert event["origin"] >= before
        assert call(emulated, "GET", path)[1]["event"]["readings"][0]["value"] == "7"
        refused = {
            "read-only": ("/api/v3/device/name/dev%201/Value", {"Value": "1"}, 405),
            "no value": (path, {"Other": "1"}, 400),
            "not text": (path, {"Setpoint": 1}, 400),
            "out of range": (path, {"Setpoint": "2147483648"}, 400),
            "unknown": ("/api/v3/device/name/dev%201/Nope", {"Nope": "1"}, 404),
        }
        for name, (target, body, expected) in refused.items():
            assert call(emulated, "PUT", target, body)[0] == expected, name
        assert len(events(emulated)) == 1, "a refused write reports nothing"
        records = [json.loads(line) for line in sink.getvalue().splitlines()]
        puts = [r for r in records if r["record"] == "request" and r["method"] == "PUT"]
        assert [r["status"] for r in puts] == [200, 405, 400, 400, 400, 404]
        assert puts[1]["message"] == "Attempt to write unwritable value Value"
    finally:
        emulated.stop()


def test_writes_can_be_held_back(metadata: Metadata) -> None:
    emulated, _ = started(metadata, put_delay_ms=200)
    try:
        start = time.monotonic()
        status, _ = call(emulated, "PUT", "/api/v3/device/name/dev%201/Ratio", {"Ratio": "0.25"})
        assert status == 200
        assert time.monotonic() - start >= 0.2
    finally:
        emulated.stop()


def test_only_the_named_resources_can_be_held_back(metadata: Metadata) -> None:
    emulated, _ = started(metadata, put_delay_ms=500, put_delay_only=frozenset({"Setpoint"}))
    try:
        start = time.monotonic()
        status, _ = call(emulated, "PUT", "/api/v3/device/name/dev%201/Ratio", {"Ratio": "0.25"})
        assert status == 200
        assert time.monotonic() - start < 0.5
        status, _ = call(emulated, "PUT", "/api/v3/device/name/dev%201/Setpoint", {"Setpoint": "3"})
        assert status == 200
        assert time.monotonic() - start >= 0.5
    finally:
        emulated.stop()


@pytest.mark.parametrize(
    ("value_type", "text", "valid"),
    [
        ("Int8", "-128", True),
        ("Int8", "128", False),
        ("Uint64", "18446744073709551615", True),
        ("Uint8", "-1", False),
        ("Float32", "1e3", True),
        ("Float64", "nan", False),
        ("Float64", "x", False),
        ("Bool", "true", True),
        ("Bool", "1", False),
        ("String", "anything", True),
        ("Binary", "x", False),
        ("Int32Array", "[1,-2,3]", True),
        ("Uint8Array", "[0, 255]", True),
        ("Uint8Array", "[256]", False),
        ("Float32Array", "[1.00000000e+00,2.5]", True),
        ("Float64Array", "[1, nan]", False),
        ("BoolArray", "[true,false]", True),
        ("BoolArray", "[1]", False),
        ("Int8Array", "[]", True),
        ("Int8Array", "[1,,2]", False),
        ("Int8Array", "1,2", False),
        ("StringArray", '["a"]', False),
    ],
)
def test_values(value_type: str, text: str, valid: bool) -> None:
    assert valid_value(value_type, text) is valid


@pytest.mark.parametrize(
    "spec", ["Value:Int32", ":Int32=1", "V:Int32:W=1", "V:Nope=1", "V:Int32=x"]
)
def test_bad_resource_specs(spec: str) -> None:
    with pytest.raises(ValueError, match=r"NAME|third|valueType|not a"):
        parse_resource(spec)


def test_the_cli_refuses_bad_resources_and_reports_a_refused_registration() -> None:
    common = [
        "edgex-device",
        "--service",
        "s",
        "--profile",
        "p",
        "--device",
        "d",
        "--bus",
        "mqtt://x",
    ]
    bad = CliRunner().invoke(app, [*common, "--metadata", "http://x", "--resource", "V:Nope=1"])
    assert bad.exit_code == 2
    refused = CliRunner().invoke(
        app, [*common, "--metadata", "http://127.0.0.1:1", "--resource", "V:Int32=1"]
    )
    assert refused.exit_code == 1
    assert "error: POST /deviceservice" in refused.output
