"""A transparent MQTT proxy that shows the connection-level packets to spbcheck.

Point the client under test at the tap instead of the broker. The tap forwards
every byte unchanged in both directions and parses a copy with
`spbcheck.mqtt_packets`, so `ConnectionChecker` can judge the CONNECT (Will, clean
session), SUBSCRIBE, PUBLISH order and DISCONNECT of each client. Its JSON records
(every packet with its time, findings, and a summary when a connection closes) go to
`sink`, or stay in `records` when there is no sink. With `server_ssl` and/or
`upstream_ssl` it terminates client TLS and/or opens TLS to the upstream broker.
"""

from __future__ import annotations

import contextlib
import json
import socket
import ssl
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import IO, Any

from spbcheck.connection import ConnectionChecker, Finding
from spbcheck.mqtt_packets import PacketError, Stream


def server_ssl_context(
    cert_file: str | Path, key_file: str | Path, client_ca: str | Path | None = None
) -> ssl.SSLContext:
    """Build a server TLS context for the tap's listening side."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
    if client_ca is not None:
        context.load_verify_locations(cafile=str(client_ca))
        context.verify_mode = ssl.CERT_REQUIRED
    return context


def client_ssl_context(
    ca_file: str | Path | None = None,
    cert_file: str | Path | None = None,
    key_file: str | Path | None = None,
) -> ssl.SSLContext:
    """Build a client TLS context for the tap's upstream broker side."""
    context = ssl.create_default_context(cafile=str(ca_file) if ca_file is not None else None)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    if cert_file is not None and key_file is not None:
        context.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
    return context


class Tap:
    def __init__(
        self,
        upstream_host: str,
        upstream_port: int,
        listen_host: str = "127.0.0.1",
        listen_port: int = 0,
        sink: IO[str] | None = None,
        clock: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
        server_ssl: ssl.SSLContext | None = None,
        upstream_ssl: ssl.SSLContext | None = None,
        upstream_hostname: str | None = None,
    ) -> None:
        self.upstream = (upstream_host, upstream_port)
        self._server_ssl = server_ssl
        self._upstream_ssl = upstream_ssl
        self._upstream_hostname = upstream_hostname or upstream_host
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
        scheme = "mqtts" if self._server_ssl is not None else "mqtt"
        return f"{scheme}://127.0.0.1:{self.port}"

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
            # When the client tried: reaching the broker or handshaking TLS can take up to 10 s,
            # so handle each connection on its own thread and never stall other clients or stop().
            accepted_ms = self.clock()
            with self._lock:
                self._sockets.add(client)
            threading.Thread(
                target=self._handle,
                args=(client, accepted_ms),
                daemon=True,
            ).start()

    def _handle(self, client: socket.socket, accepted_ms: int) -> None:
        try:
            upstream: socket.socket = socket.create_connection(self.upstream, timeout=10)
        except OSError as error:
            self.errors.append(f"cannot reach broker: {error}")
            self._release(client)
            # The client's attempt still counts: its timing shows how it retries.
            with self._lock:
                self._write({"record": "unreachable", "ms": accepted_ms, "error": str(error)})
                self._lock.notify_all()
            return
        with self._lock:
            self._sockets.add(upstream)
        if self._server_ssl is not None:
            client.settimeout(10)
            try:
                tls_client = self._server_ssl.wrap_socket(client, server_side=True)
            except OSError as error:
                self.errors.append(f"client TLS handshake failed: {error}")
                self._release(client, upstream)
                with self._lock:
                    self._write({"record": "tls-error", "ms": accepted_ms, "error": str(error)})
                    self._lock.notify_all()
                return
            with self._lock:
                self._sockets.discard(client)
                self._sockets.add(tls_client)
            client = tls_client
            client.settimeout(None)
        if self._upstream_ssl is not None:
            try:
                tls_upstream = self._upstream_ssl.wrap_socket(
                    upstream, server_hostname=self._upstream_hostname
                )
            except OSError as error:
                self.errors.append(f"cannot reach broker over TLS: {error}")
                self._release(client, upstream)
                with self._lock:
                    self._write({"record": "unreachable", "ms": accepted_ms, "error": str(error)})
                    self._lock.notify_all()
                return
            with self._lock:
                self._sockets.discard(upstream)
                self._sockets.add(tls_upstream)
            upstream = tls_upstream
        upstream.settimeout(None)
        with self._lock:
            self._next_id += 1
            connection_id = self._next_id
            self.checker.open(connection_id)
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

    def _release(self, *sockets: socket.socket) -> None:
        with self._lock:
            for sock in sockets:
                self._sockets.discard(sock)
        for sock in sockets:
            _close(sock)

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
            self._release(source, target)

    def _write(self, record: dict[str, Any]) -> None:
        """Called by the checker, always under `_lock`."""
        # Several taps on one machine can see a disconnect and reconnect in the same ms.
        record["monotonic_ns"] = time.monotonic_ns()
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
