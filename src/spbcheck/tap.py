"""A transparent MQTT proxy that shows the connection-level packets to spbcheck.

Point the client under test at the tap instead of the broker. The tap forwards
every byte unchanged in both directions and parses a copy with
`spbcheck.mqtt_packets`, so `ConnectionChecker` can judge the CONNECT (Will, clean
session), SUBSCRIBE, PUBLISH order and DISCONNECT of each client. Its JSON records
(every packet with its time, findings, and a summary when a connection closes) go to
`sink`, or stay in `records` when there is no sink. Plain TCP only: a TLS client
would need the tap to terminate TLS, which tests do not need.
"""

from __future__ import annotations

import contextlib
import json
import socket
import threading
import time
from collections.abc import Callable
from typing import IO, Any

from spbcheck.connection import ConnectionChecker, Finding
from spbcheck.mqtt_packets import PacketError, Stream


class Tap:
    def __init__(
        self,
        upstream_host: str,
        upstream_port: int,
        listen_host: str = "127.0.0.1",
        listen_port: int = 0,
        sink: IO[str] | None = None,
        clock: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self.upstream = (upstream_host, upstream_port)
        self.checker = ConnectionChecker(self._write)
        self.clock = clock
        self._sink = sink
        #: The records, when there is no sink (a long CLI run keeps nothing in memory).
        self.records: list[dict[str, Any]] = []
        self._lock = threading.Condition()
        self._server = socket.create_server((listen_host, listen_port))
        self._server.settimeout(0.2)
        self._stop = threading.Event()
        self._next_id = 0
        self._sockets: set[socket.socket] = set()
        self._thread = threading.Thread(target=self._accept, daemon=True)
        self.errors: list[str] = []

    @property
    def port(self) -> int:
        return int(self._server.getsockname()[1])

    @property
    def url(self) -> str:
        return f"mqtt://127.0.0.1:{self.port}"

    def start(self) -> Tap:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        self._server.close()
        with self._lock:
            for sock in list(self._sockets):
                _close(sock)

    def __enter__(self) -> Tap:
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        self.stop()

    @property
    def findings(self) -> list[Finding]:
        with self._lock:
            return list(self.checker.findings)

    def codes(self) -> list[str]:
        return [v.code for finding in self.findings for v in finding.violations]

    def wait_for(self, predicate: Callable[[Tap], bool], timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        with self._lock:
            while not predicate(self):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("tap condition not reached")
                self._lock.wait(min(remaining, 0.2))

    # -- proxying ----------------------------------------------------------------

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                client, _ = self._server.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            # When the client tried: reaching the broker can take up to the timeout below.
            accepted_ms = self.clock()
            try:
                upstream = socket.create_connection(self.upstream, timeout=10)
            except OSError as error:
                self.errors.append(f"cannot reach broker: {error}")
                _close(client)
                # The client's attempt still counts: its timing shows how it retries.
                with self._lock:
                    self._write({"record": "unreachable", "ms": accepted_ms, "error": str(error)})
                    self._lock.notify_all()
                continue
            upstream.settimeout(None)
            with self._lock:
                self._next_id += 1
                connection_id = self._next_id
                self.checker.open(connection_id)
                self._sockets |= {client, upstream}
            closed = threading.Event()
            for source, target, from_client in (
                (client, upstream, True),
                (upstream, client, False),
            ):
                threading.Thread(
                    target=self._pump,
                    args=(connection_id, source, target, from_client, closed),
                    daemon=True,
                ).start()

    def _pump(
        self,
        connection_id: int,
        source: socket.socket,
        target: socket.socket,
        from_client: bool,
        closed: threading.Event,
    ) -> None:
        stream = Stream()
        parse = True
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                if parse:
                    try:
                        self._observe(connection_id, stream, data, from_client)
                    except PacketError as error:
                        self.errors.append(f"connection {connection_id}: {error}")
                        parse = False
                target.sendall(data)
        except OSError:
            pass
        finally:
            if not closed.is_set():
                closed.set()
                with self._lock:
                    self.checker.close(connection_id, self.clock())
                    self._lock.notify_all()
            _close(source)
            _close(target)

    def _write(self, record: dict[str, Any]) -> None:
        """Called by the checker, always under `_lock`."""
        if self._sink is None:
            self.records.append(record)
            return
        self._sink.write(json.dumps(record) + "\n")
        self._sink.flush()

    def _observe(self, connection_id: int, stream: Stream, data: bytes, from_client: bool) -> None:
        if not from_client:
            # Server packets need the client's protocol level (MQTT 5 changes PUBLISH).
            state = self.checker.connections.get(connection_id)
            stream.mqtt5 = bool(state and state.connect and state.connect.mqtt5)
        packets = stream.feed(data)
        with self._lock:
            for packet in packets:
                if from_client:
                    self.checker.client(connection_id, packet, self.clock())
                elif connection_id in self.checker.connections:
                    self.checker.server(connection_id, packet, self.clock())
            self._lock.notify_all()


def _close(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)
    sock.close()
