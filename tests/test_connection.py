"""Packet parsing and connection-level checks, fed with exact packet sequences."""

import json
import struct
from typing import Any

import pytest

from spbcheck.codec import DataType, Metric, Payload, encode
from spbcheck.connection import ConnectionChecker, topic_matches
from spbcheck.mqtt_packets import (
    Connack,
    Connect,
    Disconnect,
    Other,
    PacketError,
    Publish,
    Stream,
    Suback,
    Subscribe,
    Will,
    frame,
)

NOW = 1_700_000_000_000


# -- packet bytes -------------------------------------------------------------------


def s(text: str) -> bytes:
    raw = text.encode()
    return struct.pack(">H", len(raw)) + raw


def b(raw: bytes) -> bytes:
    return struct.pack(">H", len(raw)) + raw


def varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte, value = value & 0x7F, value >> 7
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def packet(kind: int, flags: int, body: bytes) -> bytes:
    return bytes([kind << 4 | flags]) + varint(len(body)) + body


def connect_bytes(
    will: tuple[str, bytes, int, bool] | None,
    clean: bool = True,
    v5: bool = False,
    expiry: int = 0,
) -> bytes:
    flags = 0x02 if clean else 0
    if will:
        flags |= 0x04 | will[2] << 3 | (0x20 if will[3] else 0)
    body = s("MQTT") + bytes([5 if v5 else 4, flags]) + struct.pack(">H", 30)
    if v5:
        props = bytes([0x11]) + struct.pack(">I", expiry) if expiry else b""
        body += varint(len(props)) + props
    body += s("client")
    if will:
        if v5:
            body += varint(0)
        body += s(will[0]) + b(will[1])
    return packet(1, 0, body)


def test_frame_waits_for_complete_packets_and_parses_them() -> None:
    data = connect_bytes(("spBv1.0/G/NDEATH/N", b"x", 1, False))
    data += packet(3, 0b0011, s("spBv1.0/G/NBIRTH/N") + struct.pack(">H", 7) + b"pay")
    data += packet(8, 2, struct.pack(">H", 1) + s("spBv1.0/G/NCMD/N") + b"\x01")
    data += packet(12, 0, b"")  # PINGREQ
    data += packet(14, 0, b"")
    stream = Stream()
    assert stream.feed(data[:5]) == []
    packets = stream.feed(data[5:])
    assert packets == [
        Connect(4, True, "client", Will("spBv1.0/G/NDEATH/N", b"x", 1, False)),
        Publish("spBv1.0/G/NBIRTH/N", b"pay", 1, True),
        Subscribe((("spBv1.0/G/NCMD/N", 1),), 1),
        Other(12),
        Disconnect(0),
    ]


def test_mqtt5_properties_and_reason_codes() -> None:
    stream = Stream()
    connect = stream.feed(connect_bytes(None, clean=True, v5=True, expiry=60))[0]
    assert connect == Connect(5, True, "client", None, 60)
    props = bytes([0x23]) + struct.pack(">H", 3)
    publish = packet(3, 0, s("t") + varint(len(props)) + props + b"p")
    subscribe = packet(8, 2, struct.pack(">H", 1) + varint(0) + s("a/#") + b"\x21")
    disconnect = packet(14, 0, b"\x04\x00")
    assert stream.feed(publish + subscribe + disconnect) == [
        Publish("t", b"p", 0, False, 3),
        Subscribe((("a/#", 1),), 1),
        Disconnect(4),
    ]


@pytest.mark.parametrize(
    "data",
    [
        packet(1, 0, s("MQIsdp") + b"\x03\x02\x00\x1e" + s("c")),
        packet(1, 0, s("MQTT") + b"\x04"),
        bytes([0x30, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]),
        packet(1, 0, s("MQTT") + b"\x05\x02\x00\x1e" + varint(2) + b"\x7f\x00" + s("c")),
    ],
)
def test_malformed_packets(data: bytes) -> None:
    with pytest.raises(PacketError):
        Stream().feed(data)


def test_frame_needs_two_bytes() -> None:
    assert frame(bytearray(b"\x30")) is None


def test_suback_is_parsed_for_both_protocols() -> None:
    assert Stream().feed(packet(9, 0, struct.pack(">H", 7) + b"\x01\x80")) == [Suback(7, (1, 0x80))]
    v5 = Stream(mqtt5=True)
    assert v5.feed(packet(9, 0, struct.pack(">H", 7) + varint(0) + b"\x01")) == [Suback(7, (1,))]


@pytest.mark.parametrize(
    ("pattern", "topic", "match"),
    [
        ("spBv1.0/G/NCMD/N", "spBv1.0/G/NCMD/N", True),
        ("spBv1.0/G/#", "spBv1.0/G/NCMD/N", True),
        ("spBv1.0/+/NCMD/+", "spBv1.0/G/NCMD/N", True),
        ("spBv1.0/G/DCMD/N/+", "spBv1.0/G/DCMD/N/D", True),
        ("spBv1.0/G/NCMD", "spBv1.0/G/NCMD/N", False),
        ("spBv1.0/G/NCMD/N/x", "spBv1.0/G/NCMD/N", False),
    ],
)
def test_topic_matching(pattern: str, topic: str, match: bool) -> None:
    assert topic_matches(pattern, topic) is match


# -- checker ------------------------------------------------------------------------


def edge_will(bdseq: int) -> Will:
    payload = encode(
        Payload(timestamp=NOW, metrics=[Metric("bdSeq", datatype=DataType.INT64, value=bdseq)])
    )
    return Will("spBv1.0/G/NDEATH/N", payload, 1, False)


def nbirth(bdseq: int) -> Publish:
    payload = encode(
        Payload(
            timestamp=NOW,
            seq=0,
            metrics=[Metric("bdSeq", datatype=DataType.INT64, value=bdseq, timestamp=NOW)],
        )
    )
    return Publish("spBv1.0/G/NBIRTH/N", payload, 0, False)


def state(online: bool, timestamp: int = NOW, host: str = "h") -> bytes:
    return json.dumps({"online": online, "timestamp": timestamp}).encode()


class Run:
    def __init__(self, checker: ConnectionChecker | None = None, cid: int = 1) -> None:
        self.checker = checker or ConnectionChecker()
        self.cid = cid
        self.checker.open(cid)
        self.codes: list[str] = []

    def send(self, *packets: object, accept: bool = True) -> "Run":
        for item in packets:
            violations = self.checker.client(self.cid, item, NOW)  # type: ignore[arg-type]
            self.codes += [v.code for v in violations]
            if isinstance(item, Connect) and accept:
                self.checker.server(self.cid, Connack(True), NOW)
        return self


EDGE_SUBS = Subscribe((("spBv1.0/G/NCMD/N", 1), ("spBv1.0/G/DCMD/N/+", 1)))


def test_clean_edge_node_session() -> None:
    run = Run().send(
        Connect(4, True, "c", edge_will(0)),
        EDGE_SUBS,
        nbirth(0),
        Publish("spBv1.0/G/DBIRTH/N/D", b"", 0, False),
        Publish("spBv1.0/G/NDEATH/N", b"", 1, False),
        Disconnect(),
    )
    assert run.codes == []


def test_edge_connect_rules() -> None:
    bad_will = Will("spBv1.0/G/NDEATH/N", b"\xff", 0, True)
    run = Run().send(Connect(4, False, "c", bad_will))
    assert run.codes == ["will-payload-invalid", "will-retain", "will-qos", "clean-session"]
    run = Run().send(Connect(5, True, "c", edge_will(0), session_expiry=10))
    assert run.codes == ["clean-session"]
    assert Run().send(Connect(4, True, "c", Will("x/y", b"", 1, False))).codes == [
        "will-topic-invalid"
    ]
    no_bdseq = Will("spBv1.0/G/NDEATH/N", encode(Payload(timestamp=NOW)), 1, False)
    assert Run().send(Connect(4, True, "c", no_bdseq)).codes == ["will-payload-invalid"]


def test_edge_without_will_is_detected_at_birth() -> None:
    run = Run().send(Connect(4, False, "c", None), EDGE_SUBS, nbirth(0))
    assert run.codes == ["will-missing", "clean-session"]


def test_bdseq_increments_across_connects() -> None:
    checker = ConnectionChecker()
    first = Run(checker, 1).send(Connect(4, True, "c", edge_will(255)))
    checker.close(1, NOW)
    second = Run(checker, 2).send(Connect(4, True, "c", edge_will(0)))
    checker.close(2, NOW)
    third = Run(checker, 3).send(Connect(4, True, "c", edge_will(0)))
    assert (first.codes, second.codes, third.codes) == ([], [], ["bdseq-not-incremented"])


def test_nbirth_must_match_will_and_follow_ncmd_subscription() -> None:
    run = Run().send(Connect(4, True, "c", edge_will(4)), nbirth(5))
    assert run.codes == ["ncmd-subscribe-missing", "nbirth-bdseq-will-mismatch"]
    qos0 = Subscribe((("spBv1.0/G/NCMD/N", 0),))
    assert (
        "ncmd-subscribe-missing"
        in Run().send(Connect(4, True, "c", edge_will(0)), qos0, nbirth(0)).codes
    )


def test_birth_first_and_after_connack() -> None:
    run = Run().send(Connect(4, True, "c", edge_will(0)), accept=False)
    run.send(EDGE_SUBS, Publish("spBv1.0/G/NDATA/N", b"", 0, False))
    assert run.codes == ["publish-before-connack", "birth-not-first"]


def test_dcmd_subscription_is_a_warning() -> None:
    subs = Subscribe((("spBv1.0/G/NCMD/N", 1),))
    run = Run().send(
        Connect(4, True, "c", edge_will(0)),
        subs,
        nbirth(0),
        Publish("spBv1.0/G/DBIRTH/N/D", b"", 0, False),
    )
    assert run.codes == ["dcmd-subscribe-missing"]
    finding = run.checker.findings[-1]
    assert finding.violations[0].severity.value == "warning"
    assert finding.to_json()["client_id"] == "c"


def test_disconnect_rules() -> None:
    v311 = Run().send(Connect(4, True, "c", edge_will(0)), EDGE_SUBS, nbirth(0), Disconnect())
    assert v311.codes == ["disconnect-without-death"]
    v5 = Run().send(Connect(5, True, "c", edge_will(0)), EDGE_SUBS, nbirth(0), Disconnect(0))
    assert v5.codes == ["disconnect-without-will"]
    good = Run().send(Connect(5, True, "c", edge_will(0)), EDGE_SUBS, nbirth(0), Disconnect(4))
    assert good.codes == []


def test_duplicate_descriptor_and_host_id() -> None:
    checker = ConnectionChecker()
    Run(checker, 1).send(Connect(4, True, "a", edge_will(0)))
    assert Run(checker, 2).send(Connect(4, True, "b", edge_will(1))).codes == [
        "descriptor-duplicate"
    ]
    will = Will("spBv1.0/STATE/h", state(False), 1, True)
    Run(checker, 3).send(Connect(4, True, "h1", will))
    assert Run(checker, 4).send(Connect(4, True, "h2", will)).codes == ["host-id-duplicate"]


HOST_WILL = Will("spBv1.0/STATE/h", state(False), 1, True)
HOST_SUBS = Subscribe((("spBv1.0/G/#", 1), ("spBv1.0/STATE/h", 1)))


def test_clean_host_session() -> None:
    run = Run().send(
        Connect(4, True, "h", HOST_WILL),
        HOST_SUBS,
        Publish("spBv1.0/STATE/h", state(True), 1, True),
        Publish("spBv1.0/G/NCMD/N", b"", 0, False),
        Publish("spBv1.0/STATE/h", state(False), 1, True),
        Disconnect(),
    )
    assert run.codes == []


def test_host_death_carries_the_disconnect_time() -> None:
    checker = ConnectionChecker()
    checker.open(1)

    def at(ms: int, item: object) -> list[str]:
        return [v.code for v in checker.client(1, item, ms)]  # type: ignore[arg-type]

    assert at(NOW, Connect(4, True, "h", HOST_WILL)) == []
    checker.server(1, Connack(True), NOW)
    at(NOW, HOST_SUBS)
    at(NOW, Publish("spBv1.0/STATE/h", state(True), 1, True))
    # 5 s later the Host stops: a death with the CONNECT time is the old time.
    later = NOW + 5_000
    assert at(later, Publish("spBv1.0/STATE/h", state(False, NOW), 1, True)) == [
        "state-death-timestamp"
    ]
    assert at(later, Publish("spBv1.0/STATE/h", state(False, later - 300), 1, True)) == []
    assert at(later, Publish("spBv1.0/STATE/h", state(False, later + 120_000), 1, True)) == [
        "state-death-timestamp"
    ]


def test_host_rules() -> None:
    late = Will("spBv1.0/STATE/h", state(False, NOW - 3_600_000), 1, False)
    assert Run().send(Connect(4, True, "h", late)).codes == [
        "will-timestamp-not-current",
        "will-retain",
    ]
    online_will = Will("spBv1.0/STATE/h", state(True), 1, True)
    assert Run().send(Connect(4, True, "h", online_will)).codes == ["will-payload-invalid"]
    run = Run().send(
        Connect(4, True, "h", HOST_WILL),
        Publish("spBv1.0/STATE/h", state(True, NOW + 1), 1, True),
        Disconnect(),
    )
    assert run.codes == [
        "host-subscribe-order",
        "host-subscribe-order",
        "state-will-timestamp-mismatch",
        "disconnect-without-death",
    ]
    first_cmd = Run().send(
        Connect(4, True, "h", HOST_WILL), HOST_SUBS, Publish("spBv1.0/G/NCMD/N", b"", 0, False)
    )
    assert first_cmd.codes == ["birth-not-first"]
    no_will = Run().send(Connect(4, True, "h", None), HOST_SUBS)
    no_will.send(Publish("spBv1.0/STATE/h", state(True), 1, True))
    assert no_will.codes == ["will-missing"]


def test_other_clients_are_not_judged() -> None:
    run = Run().send(
        Connect(4, False, "sniffer", None),
        Subscribe((("spBv1.0/#", 0),)),
        Publish("not/sparkplug", b"", 0, False),
        Publish("spBv1.0/G/NCMD/N", b"", 0, False),
        Disconnect(),
    )
    assert run.codes == []


def test_host_must_publish_online_state_retained_qos1() -> None:
    run = Run().send(Connect(4, True, "h", HOST_WILL), HOST_SUBS)
    assert [v.code for v in run.checker.close(1, NOW)] == ["host-birth-missing"]
    flags = Run().send(
        Connect(4, True, "h", HOST_WILL),
        HOST_SUBS,
        Publish("spBv1.0/STATE/h", state(True), 0, False),
    )
    assert flags.codes == ["state-qos", "state-not-retained"]
    assert flags.checker.close(1, NOW) == []


def test_reconnects_are_not_duplicates() -> None:
    checker = ConnectionChecker()
    old = Run(checker, 1).send(Connect(4, True, "a", edge_will(0)), EDGE_SUBS, nbirth(0))
    old.send(Publish("spBv1.0/G/NDEATH/N", b"", 1, False), Disconnect())
    # The socket of connection 1 is not closed yet, but it sent DISCONNECT.
    assert Run(checker, 2).send(Connect(4, True, "b", edge_will(1))).codes == []
    # Same client id: the broker replaces the old session (a crash and reconnect).
    assert Run(checker, 3).send(Connect(4, True, "b", edge_will(2))).codes == []


def test_records_describe_each_packet_and_the_close() -> None:
    records: list[dict[str, Any]] = []
    run = Run(ConnectionChecker(records.append))
    run.checker.client(1, Connect(5, True, "c", edge_will(3)), NOW)
    run.checker.server(1, Connack(True), NOW + 1)
    run.checker.client(1, Subscribe(EDGE_SUBS.filters, 9), NOW + 2)
    run.checker.server(1, Suback(9, (1, 1)), NOW + 750)
    run.send(nbirth(3), Disconnect(4))
    run.checker.close(1, NOW + 801)
    assert run.codes == []
    kinds = [r["type"] if r["record"] == "packet" else r["record"] for r in records]
    assert kinds == ["CONNECT", "CONNACK", "SUBSCRIBE", "SUBACK", "PUBLISH", "DISCONNECT", "close"]
    connect, suback, disconnect, close = records[0], records[3], records[5], records[6]
    assert (connect["from"], connect["protocol"], connect["will"]) == (
        "client",
        "5.0",
        {"topic": "spBv1.0/G/NDEATH/N", "qos": 1, "retain": False, "bdseq": 3},
    )
    assert (suback["from"], suback["after_ms"], suback["reasons"]) == ("broker", 748, [1, 1])
    assert disconnect["reason"] == 4
    assert close == {
        "record": "close",
        "connection": 1,
        "ms": NOW + 801,
        "client_id": "c",
        "role": "edge",
        "descriptor": "G/N",
        "births": 1,
        "published": 1,
        "disconnect": 4,
    }
    json.dumps(records)


def test_edge_that_never_births_is_counted_until_it_does() -> None:
    records: list[dict[str, Any]] = []
    checker = ConnectionChecker(records.append)
    for cid in (1, 2):
        Run(checker, cid).send(Connect(5, True, "c", edge_will(cid)), EDGE_SUBS, Disconnect(4))
        checker.close(cid, NOW)
    Run(checker, 3).send(Connect(5, True, "c", edge_will(3)), EDGE_SUBS, nbirth(3), Disconnect(4))
    checker.close(3, NOW)
    never = [v for f in checker.findings for v in f.violations if v.code == "edge-never-born"]
    assert [v.detail for v in never] == [
        "G/N connected 1 time(s) in a row without NBIRTH",
        "G/N connected 2 time(s) in a row without NBIRTH",
    ]
    assert never[0].severity.value == "warning"
    assert checker.never_born == {}
    assert [r["births"] for r in records if r["record"] == "close"] == [0, 0, 1]
    # A bare TCP probe (no CONNECT) leaves no record.
    checker.open(4)
    checker.close(4, NOW)
    assert [r["births"] for r in records if r["record"] == "close"] == [0, 0, 1]
