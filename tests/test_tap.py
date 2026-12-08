"""The MQTT tap between real clients and a real Mosquitto."""

from __future__ import annotations

import io
import json
import os
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

import pytest
from conftest import MOSQUITTO_IMAGE, _free_port

from spbcheck.host import Host
from spbcheck.mqtt import Broker, BrokerError, Connection, Will
from spbcheck.node_sim import NodeSimulator
from spbcheck.scenario import Scenario
from spbcheck.tap import Tap, client_ssl_context, server_ssl_context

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


def _make_pki(directory: Path) -> dict[str, Path]:
    """Create a test CA, server cert (127.0.0.1/localhost), client cert, and an untrusted CA."""

    def run(*args: str) -> None:
        subprocess.run(["openssl", *args], check=True, capture_output=True)

    ext = directory / "san.cnf"
    ext.write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\n", encoding="utf-8")
    ca_key, ca_cert = directory / "ca.key", directory / "ca.crt"
    run(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-keyout",
        str(ca_key),
        "-out",
        str(ca_cert),
        "-subj",
        "/CN=spbcheck-test-ca",
    )
    other_ca = directory / "other-ca.crt"
    run(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-keyout",
        str(directory / "other-ca.key"),
        "-out",
        str(other_ca),
        "-subj",
        "/CN=spbcheck-other-ca",
    )
    paths: dict[str, Path] = {"ca": ca_cert, "other_ca": other_ca}
    for name, cn, with_san in (("server", "localhost", True), ("client", "spbcheck-client", False)):
        key, csr, cert = (
            directory / f"{name}.key",
            directory / f"{name}.csr",
            directory / f"{name}.crt",
        )
        run(
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(csr),
            "-subj",
            f"/CN={cn}",
        )
        sign = [
            "x509",
            "-req",
            "-in",
            str(csr),
            "-CA",
            str(ca_cert),
            "-CAkey",
            str(ca_key),
            "-CAcreateserial",
            "-out",
            str(cert),
            "-days",
            "2",
        ]
        if with_san:
            sign += ["-extfile", str(ext)]
        run(*sign)
        key.chmod(0o644)
        cert.chmod(0o644)
        paths[f"{name}_key"], paths[f"{name}_cert"] = key, cert
    ca_cert.chmod(0o644)
    return paths


def test_tls_and_mtls_through_the_tap() -> None:
    if shutil.which("docker") is None:
        if os.environ.get("CI"):
            pytest.fail("broker tests need Docker in CI")
        pytest.skip("Docker is not available")

    with tempfile.TemporaryDirectory(prefix="spbcheck-tls-") as cert_root:
        cert_dir = Path(cert_root)
        cert_dir.chmod(0o755)
        pki = _make_pki(cert_dir)
        port = _free_port()
        conf = cert_dir / "mosquitto.conf"
        conf.write_text(
            "listener 8883 0.0.0.0\n"
            "allow_anonymous true\n"
            "cafile /certs/ca.crt\n"
            "certfile /certs/server.crt\n"
            "keyfile /certs/server.key\n"
            "require_certificate true\n",
            encoding="utf-8",
        )
        conf.chmod(0o644)
        container = subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "-p",
                f"127.0.0.1:{port}:8883",
                "-v",
                f"{cert_dir}:/certs:ro",
                MOSQUITTO_IMAGE,
                "mosquitto",
                "-c",
                "/certs/mosquitto.conf",
            ],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        try:
            probe_ssl = client_ssl_context(pki["ca"], pki["client_cert"], pki["client_key"])
            deadline = time.monotonic() + 20.0
            while True:
                try:
                    with (
                        socket.create_connection(("127.0.0.1", port), timeout=1) as raw,
                        probe_ssl.wrap_socket(raw, server_hostname="localhost"),
                    ):
                        break
                except OSError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.2)

            # Direct mTLS to Mosquitto + TLS-terminating tap with client cert requirement.
            direct = Broker(
                f"mqtts://127.0.0.1:{port}",
                ca_file=str(pki["ca"]),
                cert_file=str(pki["client_cert"]),
                key_file=str(pki["client_key"]),
            )
            with Tap(
                "127.0.0.1",
                port,
                server_ssl=server_ssl_context(pki["server_cert"], pki["server_key"], pki["ca"]),
                upstream_ssl=client_ssl_context(pki["ca"], pki["client_cert"], pki["client_key"]),
                upstream_hostname="localhost",
            ) as tap:
                assert tap.url.startswith("mqtts://")
                plan = scenario()
                host = Host(direct, host_id=f"h-{uuid.uuid4().hex[:8]}", groups=(plan.group,))
                host.start()
                via = Broker(
                    tap.url,
                    ca_file=str(pki["ca"]),
                    cert_file=str(pki["client_cert"]),
                    key_file=str(pki["client_key"]),
                )
                simulator = NodeSimulator(via, plan)
                simulator.connect()
                simulator.data({"m": 7}, "d")
                simulator.disconnect()
                host.stop()
                tap.wait_for(lambda t: not t.checker.connections)
                assert errors(tap) == []
                assert any(r.get("type") == "CONNECT" for r in tap.records)

                # Wrong CA fails TLS handshake: tap records tls-error and zero new CONNECTs.
                bad_ca = Broker(
                    tap.url,
                    ca_file=str(pki["other_ca"]),
                    cert_file=str(pki["client_cert"]),
                    key_file=str(pki["client_key"]),
                )
                with pytest.raises(BrokerError):
                    Connection(bad_ca, timeout=3.0).connect()
                tap.wait_for(lambda t: any(r["record"] == "tls-error" for r in t.records))

                # Missing client cert on mTLS tap fails handshake too.
                no_client_cert = Broker(tap.url, ca_file=str(pki["ca"]))
                with pytest.raises(BrokerError):
                    Connection(no_client_cert, timeout=3.0).connect()

                # A stalled client that never sends a TLS ClientHello must not block another client
                # or delay tap.stop().
                with socket.create_connection(("127.0.0.1", tap.port)):
                    second = Connection(via, timeout=3.0)
                    second.connect()
                    second.close()
                    tap.wait_for(lambda t: not t.checker.connections)
                started_stop = time.monotonic()
            assert time.monotonic() - started_stop < 2.0

            # Plain URL with TLS files is refused before connecting.
            with pytest.raises(BrokerError, match="mqtts://"):
                Connection(Broker("mqtt://127.0.0.1:1883", ca_file=str(pki["ca"])))

            # Upstream TLS mismatch records unreachable.
            with Tap(
                "127.0.0.1",
                port,
                upstream_ssl=client_ssl_context(pki["other_ca"]),
            ) as bad_up:
                with socket.create_connection(("127.0.0.1", bad_up.port)) as raw:
                    assert raw.recv(10) == b""
                bad_up.wait_for(lambda t: any(r["record"] == "unreachable" for r in t.records))
        finally:
            subprocess.run(["docker", "rm", "-f", container], check=False, capture_output=True)
