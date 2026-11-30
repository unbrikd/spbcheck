"""An emulated EdgeX device, for testing an EdgeX application service
without a real field device.

It is spbcheck's partner on the EdgeX side, as the Host and the node simulator are on the
Sparkplug side. Like a device service, it:
- registers its device service, profile and device in Core Metadata (and removes them on
  stop);
- answers the device service API that Core Command calls: GET and PUT of a resource;
- publishes its readings on the EdgeX message bus: when a GET asks for an event
  (`ds-pushevent`), and after every accepted write, stamped with the time of the write.

It is the only spbcheck tool that connects to an EdgeX message bus, and there it only
publishes its own device's events. Every request it serves becomes one JSON record, so a
test can tell exactly what reached the device. `put_delay_ms` holds every write back, or
only the writes of the resources in `put_delay_only`, to test a caller's time limit.
"""

from __future__ import annotations

import base64
import json
import math
import sys
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import IO, Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, unquote, urlparse
from urllib.request import Request, urlopen

from spbcheck.mqtt import Broker, Connection

API = "/api/v3"
_INT_RANGES = {
    "Int8": (-(2**7), 2**7 - 1),
    "Int16": (-(2**15), 2**15 - 1),
    "Int32": (-(2**31), 2**31 - 1),
    "Int64": (-(2**63), 2**63 - 1),
    "Uint8": (0, 2**8 - 1),
    "Uint16": (0, 2**16 - 1),
    "Uint32": (0, 2**32 - 1),
    "Uint64": (0, 2**64 - 1),
}
_ELEMENT_TYPES = (*_INT_RANGES, "Float32", "Float64", "Bool")
VALUE_TYPES = frozenset({*_ELEMENT_TYPES, "String", *(f"{t}Array" for t in _ELEMENT_TYPES)})


class EdgexError(RuntimeError):
    """Core Metadata refused or could not be reached."""


@dataclass
class Resource:
    """One device resource: its EdgeX valueType, whether it can be written, and its value
    as EdgeX text."""

    name: str
    value_type: str
    writable: bool
    value: str


def valid_value(value_type: str, text: str) -> bool:
    """Whether `text` is a value of this EdgeX valueType, as a device service parses it.

    An array is `[e1,e2]` with each element valid for its element type; spaces after the
    commas are allowed, as EdgeX's Go services write them."""
    if value_type.endswith("Array"):
        element = value_type.removesuffix("Array")
        items = text.strip()
        if element not in _ELEMENT_TYPES or not (items.startswith("[") and items.endswith("]")):
            return False
        items = items[1:-1].strip()
        return not items or all(valid_value(element, item.strip()) for item in items.split(","))
    if value_type in _INT_RANGES:
        try:
            number = int(text)
        except ValueError:
            return False
        low, high = _INT_RANGES[value_type]
        return low <= number <= high
    if value_type in ("Float32", "Float64"):
        try:
            return math.isfinite(float(text))
        except ValueError:
            return False
    if value_type == "Bool":
        return text in ("true", "false")
    return value_type == "String"


def parse_resource(spec: str) -> Resource:
    """`NAME:TYPE[:RW]=VALUE`, for example `Setpoint:Int32:RW=0` or `Value:Int32=42`."""
    left, equals, value = spec.partition("=")
    parts = left.split(":")
    if not equals or len(parts) not in (2, 3) or not parts[0]:
        raise ValueError(f"{spec!r} is not NAME:TYPE[:RW]=VALUE")
    if len(parts) == 3 and parts[2] != "RW":
        raise ValueError(f"{spec!r}: the third part can only be RW")
    if parts[1] not in VALUE_TYPES:
        raise ValueError(f"{spec!r}: valueType must be one of {', '.join(sorted(VALUE_TYPES))}")
    if not valid_value(parts[1], value):
        raise ValueError(f"{spec!r}: {value!r} is not a {parts[1]} value")
    return Resource(parts[0], parts[1], len(parts) == 3, value)


def event_message(
    service: str, profile: str, device: str, resource: Resource, origin_ns: int
) -> tuple[str, bytes]:
    """The bus topic and message of one reading, as a device service publishes it: an EdgeX
    message envelope whose payload is the base64 of the event request."""
    reading = {
        "id": str(uuid.uuid4()),
        "origin": origin_ns,
        "deviceName": device,
        "profileName": profile,
        "resourceName": resource.name,
        "valueType": resource.value_type,
        "value": resource.value,
    }
    event = {
        "apiVersion": "v3",
        "id": str(uuid.uuid4()),
        "deviceName": device,
        "profileName": profile,
        "sourceName": resource.name,
        "origin": origin_ns,
        "readings": [reading],
    }
    payload = base64.b64encode(json.dumps({"apiVersion": "v3", "event": event}).encode()).decode()
    envelope = {
        "apiVersion": "v3",
        "correlationID": str(uuid.uuid4()),
        "contentType": "application/json",
        "payload": payload,
    }
    topic = f"edgex/events/device/{service}/{profile}/{device}/{resource.name}"
    return topic, json.dumps(envelope).encode()


def _stderr(text: str) -> None:
    print(text, file=sys.stderr, flush=True)


class EdgexDevice:
    """One emulated device of one emulated device service (see the module text).

    `advertise` is the address Core Command calls, when it differs from the local one (for
    example a reverse SSH forward from the gateway); by default `http://127.0.0.1:<port>`.
    """

    def __init__(
        self,
        *,
        service: str,
        profile: str,
        device: str,
        resources: list[Resource],
        metadata: str,
        bus: Broker,
        port: int = 0,
        advertise: str | None = None,
        put_delay_ms: int = 0,
        put_delay_only: frozenset[str] = frozenset(),
        sink: IO[str] | None = None,
        log: Callable[[str], None] = _stderr,
    ) -> None:
        self.service = service
        self.profile = profile
        self.device = device
        self.resources = {resource.name: resource for resource in resources}
        self.put_delay_ms = put_delay_ms
        self.put_delay_only = put_delay_only
        self._metadata = metadata.rstrip("/")
        self._bus = Connection(bus)
        self._sink = sink
        self._log = log
        self._lock = threading.Lock()
        self._server = ThreadingHTTPServer(("127.0.0.1", port), self._handler())
        self._server.daemon_threads = True
        self.advertise = advertise or f"http://127.0.0.1:{self.port}"
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    def start(self) -> None:
        self._bus.connect()
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        resources = [
            {
                "name": r.name,
                "isHidden": False,
                "properties": {"valueType": r.value_type, "readWrite": "RW" if r.writable else "R"},
            }
            for r in self.resources.values()
        ]
        service = {"name": self.service, "baseAddress": self.advertise, "adminState": "UNLOCKED"}
        self._add("/deviceservice", {"service": service})
        self._add(
            "/deviceprofile", {"profile": {"name": self.profile, "deviceResources": resources}}
        )
        device = {
            "name": self.device,
            "serviceName": self.service,
            "profileName": self.profile,
            "adminState": "UNLOCKED",
            "operatingState": "UP",
            "protocols": {"emulated": {"by": "spbcheck"}},
        }
        # Core Metadata would otherwise ask the owning service to validate the device over
        # the EdgeX bus; this emulator accepts every device it owns.
        self._add("/device?bypassValidation=true", {"device": device})

    def stop(self) -> None:
        """Remove the device, profile and service from Core Metadata, then stop serving."""
        for path in (
            f"/device/name/{quote(self.device, safe='')}",
            f"/deviceprofile/name/{quote(self.profile, safe='')}",
            f"/deviceservice/name/{quote(self.service, safe='')}",
        ):
            try:
                self._call("DELETE", path)
            except EdgexError as error:
                self._log(f"cleanup: {error}")
        self._server.shutdown()
        self._server.server_close()
        self._bus.close()

    def publish(self, resource: Resource, origin_ns: int) -> None:
        topic, message = event_message(self.service, self.profile, self.device, resource, origin_ns)
        self._bus.publish(topic, message, qos=0, wait=False)
        self.record(
            {
                "record": "event",
                "resource": resource.name,
                "value": resource.value,
                "origin": origin_ns,
            }
        )

    # -- Core Metadata ------------------------------------------------------------------

    def _call(self, method: str, path: str, body: Any = None) -> Any:
        data = None if body is None else json.dumps(body).encode()
        request = Request(f"{self._metadata}{API}{path}", data=data, method=method)
        request.add_header("Content-Type", "application/json")
        try:
            with urlopen(request, timeout=10) as response:
                text = response.read().decode()
        except HTTPError as error:
            raise EdgexError(
                f"{method} {path}: HTTP {error.code}: {error.read().decode()}"
            ) from error
        except URLError as error:
            raise EdgexError(f"{method} {path}: {error.reason}") from error
        return json.loads(text) if text else None

    def _add(self, path: str, item: dict[str, Any]) -> None:
        """Core Metadata answers a batch add with one status per item (HTTP 207)."""
        answers: Any = self._call("POST", path, [{"apiVersion": "v3", **item}])
        items: list[Any] = cast(list[Any], answers) if isinstance(answers, list) else [answers]
        for answer in items:
            fields = cast(dict[str, Any], answer) if isinstance(answer, dict) else {}
            if fields.get("statusCode") != 201:
                raise EdgexError(f"POST {path}: {answer}")

    # -- device service API ---------------------------------------------------------------

    def record(self, record: dict[str, Any]) -> None:
        """Write one JSON record, with its time, to the sink."""
        if self._sink is None:
            return
        with self._lock:
            self._sink.write(json.dumps({"time_ns": time.time_ns(), **record}) + "\n")
            self._sink.flush()

    def serve(self, method: str, path: str, body: bytes) -> tuple[int, dict[str, Any]]:
        """Answer one request of the device service API: the status and the response fields."""
        url = urlparse(path)
        query = {key: values[-1] for key, values in parse_qs(url.query).items()}
        if url.path == f"{API}/ping" and method == "GET":
            return 200, {"apiVersion": "v3", "timestamp": time.ctime(), "serviceName": self.service}
        parts = url.path.split("/")
        if parts[:5] != ["", "api", "v3", "device", "name"] or len(parts) != 7:
            return 404, {"message": f"no such endpoint: {method} {url.path}"}
        device, command = unquote(parts[5]), unquote(parts[6])
        resource = self.resources.get(command) if device == self.device else None
        if resource is None:
            return 404, {"message": f"device {device} has no resource {command}"}
        if method == "GET":
            return self._get(resource, query)
        return self._put(resource, body)

    def _get(self, resource: Resource, query: dict[str, str]) -> tuple[int, dict[str, Any]]:
        origin = time.time_ns()
        with self._lock:
            current = Resource(
                resource.name, resource.value_type, resource.writable, resource.value
            )
        if query.get("ds-pushevent") == "true":
            self.publish(current, origin)
        if query.get("ds-returnevent") == "false":
            return 200, {}
        _, message = event_message(self.service, self.profile, self.device, current, origin)
        envelope = json.loads(message)
        event = json.loads(base64.b64decode(envelope["payload"]))["event"]
        return 200, {"event": event}

    def _put(self, resource: Resource, body: bytes) -> tuple[int, dict[str, Any]]:
        if not resource.writable:
            return 405, {"message": f"Attempt to write unwritable value {resource.name}"}
        try:
            request = json.loads(body or b"{}")
        except ValueError:
            return 400, {"message": "the body is not JSON"}
        fields = cast(dict[str, Any], request) if isinstance(request, dict) else {}
        value = fields.get(resource.name)
        if not isinstance(value, str):
            return 400, {"message": f"No value supplied for {resource.name}"}
        if not valid_value(resource.value_type, value):
            return 400, {"message": f'Unable to parse "{value}" for {resource.name}'}
        if self.put_delay_ms and (not self.put_delay_only or resource.name in self.put_delay_only):
            time.sleep(self.put_delay_ms / 1000)
        with self._lock:
            resource.value = value
        self.publish(Resource(resource.name, resource.value_type, True, value), time.time_ns())
        return 200, {}

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self, method: str) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                status, fields = owner.serve(method, self.path, body)
                owner.record(
                    {
                        "record": "request",
                        "method": method,
                        "path": self.path,
                        "body": body.decode(errors="replace"),
                        "status": status,
                        "message": fields.get("message", ""),
                    }
                )
                data = json.dumps({"apiVersion": "v3", "statusCode": status, **fields}).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self) -> None:
                self._answer("GET")

            def do_PUT(self) -> None:
                self._answer("PUT")

            def log_message(self, format: str, *args: Any) -> None:
                pass  # every request is a record already

        return Handler
