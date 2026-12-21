"""Pure checks of Sparkplug rules that need the client's own MQTT packets.

The broker hides CONNECT (Will, clean session), SUBSCRIBE and DISCONNECT from
other clients, so these rules are only observable on the client's connection.
`spbcheck.tap` feeds every packet of every proxied connection here. Like the
session tracker, this has no sockets and no clock: tests feed exact sequences.

A connection is judged as an Edge Node when its Will or first Sparkplug publish
is an NDEATH/NBIRTH, and as a Host when it is a STATE topic. Other clients (for
example sniffers) are not judged.

Besides findings, the checker describes what it saw as JSON records, passed to
`on_record`: one `packet` record per packet (with its time, and for SUBACK the delay
since its SUBSCRIBE), one `finding` record per finding, and one `close` record per
connection that sent CONNECT, so a test can confirm the protocol version, the Will or
the DISCONNECT reason even when nothing is wrong.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from spbcheck.codec import CodecError, DataType, decode
from spbcheck.mqtt_packets import (
    DISCONNECT_WITH_WILL,
    OTHER_NAMES,
    Connack,
    Connect,
    Disconnect,
    Other,
    Packet,
    Publish,
    Suback,
    Subscribe,
)
from spbcheck.session import BDSEQ, Violation
from spbcheck.topic import MessageType, Topic, TopicError

#: Allowed distance between a Host's Will timestamp and the CONNECT time.
CLOCK_TOLERANCE_MS = 60_000
#: Network delay allowed when comparing a Host's own clock with the time the tap saw pass.
ELAPSED_TOLERANCE_MS = 1_000


class Role(StrEnum):
    UNKNOWN = "unknown"
    EDGE = "edge"
    HOST = "host"


def topic_matches(pattern: str, topic: str) -> bool:
    """MQTT topic filter matching (+ and #)."""
    want, have = pattern.split("/"), topic.split("/")
    for index, part in enumerate(want):
        if part == "#":
            return True
        if index >= len(have) or (part != "+" and part != have[index]):
            return False
    return len(want) == len(have)


def _parse(topic: str) -> Topic | None:
    try:
        return Topic.parse(topic)
    except TopicError:
        return None


@dataclass
class ConnectionState:
    connection_id: int
    connect: Connect | None = None
    connect_ms: int = 0
    accepted: bool = False
    role: Role = Role.UNKNOWN
    descriptor: str | None = None  # "group/node" or the host id
    will_bdseq: int | None = None
    will_timestamp: int | None = None
    subscriptions: list[tuple[str, int]] = field(default_factory=list[tuple[str, int]])
    published: int = 0
    births: int = 0
    ndeath_sent: bool = False
    offline_state_sent: bool = False
    online_state_sent: bool = False
    disconnected: bool = False
    disconnect_reason: int | None = None
    #: SUBSCRIBE packet id -> time it was sent, until its SUBACK.
    subscribed_ms: dict[int, int] = field(default_factory=dict[int, int])


@dataclass
class Finding:
    connection_id: int
    client_id: str
    packet: str
    violations: list[Violation]

    def to_json(self) -> dict[str, Any]:
        return {
            "record": "finding",
            "connection": self.connection_id,
            "client_id": self.client_id,
            "packet": self.packet,
            "violations": [
                {"code": v.code, "severity": v.severity.value, "detail": v.detail}
                for v in self.violations
            ],
        }


def _ignore(_record: dict[str, Any]) -> None:
    pass


def _describe(packet: Packet) -> dict[str, Any]:
    """The packet as a JSON record, without its payload."""
    if isinstance(packet, Connect):
        will = packet.will
        return {
            "type": "CONNECT",
            "protocol": "5.0" if packet.mqtt5 else "3.1.1",
            "client_id": packet.client_id,
            "clean": packet.clean,
            "session_expiry": packet.session_expiry,
            "will": None
            if will is None
            else {"topic": will.topic, "qos": will.qos, "retain": will.retain},
        }
    if isinstance(packet, Connack):
        return {"type": "CONNACK", "success": packet.success}
    if isinstance(packet, Publish):
        return {
            "type": "PUBLISH",
            "topic": packet.topic,
            "qos": packet.qos,
            "retain": packet.retain,
        }
    if isinstance(packet, Subscribe):
        return {
            "type": "SUBSCRIBE",
            "packet_id": packet.packet_id,
            "filters": [list(item) for item in packet.filters],
        }
    if isinstance(packet, Suback):
        return {"type": "SUBACK", "packet_id": packet.packet_id, "reasons": list(packet.reasons)}
    if isinstance(packet, Disconnect):
        return {"type": "DISCONNECT", "reason": packet.reason}
    assert isinstance(packet, Other)
    return {"type": OTHER_NAMES.get(packet.packet_type, str(packet.packet_type))}


class ConnectionChecker:
    """Follows every proxied client connection and reports connection-level violations."""

    def __init__(self, on_record: Callable[[dict[str, Any]], None] = _ignore) -> None:
        self.connections: dict[int, ConnectionState] = {}
        #: Last Will bdSeq per Edge Node descriptor, across connections.
        self.last_bdseq: dict[str, int] = {}
        #: Edge Node connections in a row that closed without NBIRTH, per descriptor.
        self.never_born: dict[str, int] = {}
        self.findings: list[Finding] = []
        #: Every judged connection that has closed: (client id, role, descriptor, Will?).
        self.history: list[tuple[str, Role, str | None, bool]] = []
        self._on_record = on_record

    def open(self, connection_id: int) -> None:
        self.connections[connection_id] = ConnectionState(connection_id)

    def client(self, connection_id: int, packet: Packet, now_ms: int) -> list[Violation]:
        """A packet sent by the client towards the broker."""
        state = self.connections[connection_id]
        violations: list[Violation] = []
        if isinstance(packet, Connect):
            self._connect(state, packet, now_ms, violations)
        elif isinstance(packet, Subscribe):
            state.subscriptions.extend(packet.filters)
            state.subscribed_ms[packet.packet_id] = now_ms
        elif isinstance(packet, Publish):
            self._publish(state, packet, now_ms, violations)
        elif isinstance(packet, Disconnect):
            self._disconnect(state, packet, violations)
            state.disconnected = True  # ended now, even if the socket closes later
            state.disconnect_reason = packet.reason
        record = self._packet(state, packet, now_ms, "client")
        if record["type"] == "CONNECT" and record["will"] and state.will_bdseq is not None:
            record["will"]["bdseq"] = state.will_bdseq
        self._on_record(record)
        self._record(state, type(packet).__name__, violations)
        return violations

    def server(self, connection_id: int, packet: Packet, now_ms: int) -> None:
        """A packet sent by the broker towards the client."""
        state = self.connections[connection_id]
        if isinstance(packet, Connack):
            state.accepted = packet.success
        record = self._packet(state, packet, now_ms, "broker")
        if isinstance(packet, Publish) and packet.topic.startswith("spBv1.0/STATE/"):
            fields = _state_json(packet.payload)
            if fields and fields["timestamp"] >= 0:
                record.update(online=fields["online"], timestamp=fields["timestamp"])
        if isinstance(packet, Suback) and packet.packet_id in state.subscribed_ms:
            record["after_ms"] = now_ms - state.subscribed_ms.pop(packet.packet_id)
        self._on_record(record)

    def close(self, connection_id: int, now_ms: int) -> list[Violation]:
        """The TCP connection ended (DISCONNECT, crash or broker close)."""
        state = self.connections.pop(connection_id, None)
        violations: list[Violation] = []
        if state is not None:
            state.disconnected = True
            if state.role is Role.HOST and state.accepted and not state.online_state_sent:
                violations.append(
                    Violation(
                        "host-birth-missing", f"{state.descriptor} never published online STATE"
                    )
                )
            if state.role is Role.EDGE and state.accepted and state.descriptor is not None:
                self._never_born(state, violations)
            self._record(state, "close", violations)
            client = state.connect.client_id if state.connect else ""
            if state.role is not Role.UNKNOWN:
                will = state.connect is not None and state.connect.will is not None
                self.history.append((client, state.role, state.descriptor, will))
            if state.connect is not None:  # not a bare TCP probe
                self._on_record(
                    {
                        "record": "close",
                        "connection": connection_id,
                        "ms": now_ms,
                        "client_id": client,
                        "role": state.role.value,
                        "descriptor": state.descriptor,
                        "births": state.births,
                        "published": state.published,
                        "disconnect": state.disconnect_reason,
                    }
                )
        return violations

    def _never_born(self, state: ConnectionState, out: list[Violation]) -> None:
        """A client that keeps connecting without a birth (for example a failed subscribe)."""
        assert state.descriptor is not None
        if state.births:
            self.never_born.pop(state.descriptor, None)
            return
        count = self.never_born[state.descriptor] = self.never_born.get(state.descriptor, 0) + 1
        out.append(
            Violation(
                "edge-never-born",
                f"{state.descriptor} connected {count} time(s) in a row without NBIRTH",
            )
        )

    @staticmethod
    def _packet(state: ConnectionState, packet: Packet, now_ms: int, origin: str) -> dict[str, Any]:
        return {
            "record": "packet",
            "connection": state.connection_id,
            "ms": now_ms,
            "from": origin,
            **_describe(packet),
        }

    # -- packets ---------------------------------------------------------------

    def _connect(
        self, state: ConnectionState, packet: Connect, now_ms: int, out: list[Violation]
    ) -> None:
        state.connect, state.connect_ms = packet, now_ms
        will = packet.will
        if will is None:
            return
        topic = _parse(will.topic)
        if topic is None or topic.message_type not in (MessageType.NDEATH, MessageType.STATE):
            out.append(Violation("will-topic-invalid", f"Will topic {will.topic!r}"))
            return
        if topic.message_type is MessageType.NDEATH:
            self._edge(state, f"{topic.group}/{topic.node}", out)
            self._edge_will(state, will.payload, out)
            if will.retain:
                out.append(Violation("will-retain", "the NDEATH Will must not be retained"))
        else:
            self._host(state, topic.host_id or "", out)
            self._host_will(state, will.payload, now_ms, out)
            if not will.retain:
                out.append(Violation("will-retain", "the STATE Will must be retained"))
        if will.qos != 1:
            out.append(Violation("will-qos", f"Will QoS is {will.qos}, must be 1"))
        self._clean(packet, out)

    @staticmethod
    def _clean(packet: Connect, out: list[Violation]) -> None:
        if not packet.clean:
            flag = "Clean Start" if packet.mqtt5 else "Clean Session"
            out.append(Violation("clean-session", f"{flag} is false"))
        if packet.mqtt5 and packet.session_expiry != 0:
            out.append(
                Violation("clean-session", f"Session Expiry Interval is {packet.session_expiry}")
            )

    def _edge_will(self, state: ConnectionState, payload: bytes, out: list[Violation]) -> None:
        try:
            decoded = decode(payload, {BDSEQ: DataType.INT64})
        except CodecError as error:
            out.append(Violation("will-payload-invalid", f"NDEATH Will: {error}"))
            return
        bdseq = next((m for m in decoded.metrics if m.name == BDSEQ), None)
        if (
            bdseq is None
            or not isinstance(bdseq.value, int)
            or bdseq.datatype is not DataType.INT64
        ):
            out.append(Violation("will-payload-invalid", "NDEATH Will needs bdSeq Int64"))
            return
        state.will_bdseq = bdseq.value
        assert state.descriptor is not None
        previous = self.last_bdseq.get(state.descriptor)
        if previous is not None and bdseq.value != (previous + 1) % 256:
            out.append(
                Violation(
                    "bdseq-not-incremented",
                    f"Will bdSeq {bdseq.value} after {previous} on the previous CONNECT",
                )
            )
        self.last_bdseq[state.descriptor] = bdseq.value

    @staticmethod
    def _host_will(
        state: ConnectionState, payload: bytes, now_ms: int, out: list[Violation]
    ) -> None:
        fields = _state_json(payload)
        if fields is None or fields["online"] is not False:
            out.append(
                Violation("will-payload-invalid", 'STATE Will must be {"online": false, ...}')
            )
            return
        state.will_timestamp = fields["timestamp"]
        if abs(fields["timestamp"] - now_ms) > CLOCK_TOLERANCE_MS:
            out.append(
                Violation(
                    "will-timestamp-not-current",
                    f"Will timestamp {fields['timestamp']} vs CONNECT at {now_ms}",
                )
            )

    def _edge(self, state: ConnectionState, descriptor: str, out: list[Violation]) -> None:
        state.role, state.descriptor = Role.EDGE, descriptor
        self._unique(state, out, "descriptor-duplicate")

    def _host(self, state: ConnectionState, host_id: str, out: list[Violation]) -> None:
        state.role, state.descriptor = Role.HOST, host_id
        self._unique(state, out, "host-id-duplicate")

    def _unique(self, state: ConnectionState, out: list[Violation], code: str) -> None:
        client = state.connect.client_id if state.connect else None
        for other in self.connections.values():
            if (
                other is not state
                and not other.disconnected
                # The same client id takes over the old session at the broker.
                and not (other.connect is not None and other.connect.client_id == client)
                and other.role is state.role
                and other.descriptor == state.descriptor
            ):
                out.append(
                    Violation(
                        code,
                        f"{state.descriptor} is already used by connection {other.connection_id}",
                    )
                )
                return

    def _publish(
        self, state: ConnectionState, packet: Publish, now_ms: int, out: list[Violation]
    ) -> None:
        topic = _parse(packet.topic)
        if topic is None:
            return
        if not state.accepted:
            out.append(Violation("publish-before-connack", packet.topic))
        kind = topic.message_type
        first = state.published == 0
        state.published += 1
        if state.role is Role.UNKNOWN:
            if kind is MessageType.NBIRTH:
                self._edge(state, f"{topic.group}/{topic.node}", out)
            elif kind is MessageType.STATE and topic.host_id:
                self._host(state, topic.host_id, out)
            else:
                return
            out.append(Violation("will-missing", f"{state.role} CONNECT had no Will"))
            if state.connect is not None:
                self._clean(state.connect, out)
        if state.role is Role.EDGE:
            self._edge_publish(state, topic, packet, first, out)
        else:
            self._host_publish(state, topic, packet, first, now_ms, out)

    def _edge_publish(
        self,
        state: ConnectionState,
        topic: Topic,
        packet: Publish,
        first: bool,
        out: list[Violation],
    ) -> None:
        kind = topic.message_type
        if first and kind is not MessageType.NBIRTH:
            out.append(Violation("birth-not-first", f"first publish is {kind}"))
        if kind is MessageType.NDEATH:
            state.ndeath_sent = True
        elif kind is MessageType.NBIRTH:
            state.ndeath_sent = False
            state.births += 1
            self._nbirth(state, topic, packet, out)
        elif kind is MessageType.DBIRTH:
            command = str(
                Topic(MessageType.DCMD, group=topic.group, node=topic.node, device=topic.device)
            )
            self._subscribed(state, command, "dcmd-subscribe-missing", out)

    def _nbirth(
        self, state: ConnectionState, topic: Topic, packet: Publish, out: list[Violation]
    ) -> None:
        command = str(Topic(MessageType.NCMD, group=topic.group, node=topic.node))
        self._subscribed(state, command, "ncmd-subscribe-missing", out)
        try:
            payload = decode(packet.payload)
        except CodecError:
            return  # the session tracker reports payload errors
        bdseq = next((m for m in payload.metrics if m.name == BDSEQ), None)
        value = bdseq.value if bdseq is not None else None
        if state.will_bdseq is not None and value != state.will_bdseq:
            out.append(
                Violation(
                    "nbirth-bdseq-will-mismatch",
                    f"NBIRTH bdSeq {value} != Will bdSeq {state.will_bdseq}",
                )
            )

    @staticmethod
    def _subscribed(state: ConnectionState, topic: str, code: str, out: list[Violation]) -> None:
        if not any(qos == 1 and topic_matches(f, topic) for f, qos in state.subscriptions):
            out.append(Violation(code, f"no QoS 1 subscription covers {topic}"))

    def _host_publish(
        self,
        state: ConnectionState,
        topic: Topic,
        packet: Publish,
        first: bool,
        now_ms: int,
        out: list[Violation],
    ) -> None:
        own = topic.message_type is MessageType.STATE and topic.host_id == state.descriptor
        fields = _state_json(packet.payload) if own else None
        online = fields is not None and fields["online"] is True
        if first and not online:
            out.append(Violation("birth-not-first", f"first publish is {packet.topic}"))
        if not own or fields is None:
            return
        if packet.qos != 1:
            out.append(Violation("state-qos", f"STATE published with QoS {packet.qos}"))
        if not packet.retain:
            out.append(Violation("state-not-retained", "STATE published without retain"))
        if not online:
            state.offline_state_sent = True
            self._death_timestamp(state, fields["timestamp"], now_ms, out)
            return
        state.online_state_sent = True
        own_topic = str(Topic(MessageType.STATE, host_id=state.descriptor))
        if not any(topic_matches(f, own_topic) for f, _ in state.subscriptions):
            out.append(
                Violation("host-subscribe-order", f"{own_topic} not subscribed before birth")
            )
        if not any(
            f.startswith("spBv1.0/") and not f.startswith("spBv1.0/STATE/")
            for f, _ in state.subscriptions
        ):
            out.append(
                Violation("host-subscribe-order", "no spBv1.0 namespace subscription before birth")
            )
        if state.will_timestamp is not None and fields["timestamp"] != state.will_timestamp:
            out.append(
                Violation(
                    "state-will-timestamp-mismatch",
                    f"online STATE {fields['timestamp']} != Will {state.will_timestamp}",
                )
            )

    @staticmethod
    def _death_timestamp(
        state: ConnectionState, stamp: int, now_ms: int, out: list[Violation]
    ) -> None:
        """A Host's own offline STATE carries the time it disconnects: it is current, and it
        has moved on from the Will's CONNECT time by as much time as the tap saw pass."""
        elapsed = now_ms - state.connect_ms
        lagging = (
            state.will_timestamp is not None
            and elapsed - (stamp - state.will_timestamp) > ELAPSED_TOLERANCE_MS
        )
        if lagging or abs(stamp - now_ms) > CLOCK_TOLERANCE_MS:
            out.append(
                Violation(
                    "state-death-timestamp",
                    f"offline STATE {stamp} is not the time of the disconnect "
                    f"(Will {state.will_timestamp}, {elapsed} ms earlier)",
                )
            )

    @staticmethod
    def _disconnect(state: ConnectionState, packet: Disconnect, out: list[Violation]) -> None:
        if state.role is Role.EDGE:
            mqtt5 = state.connect is not None and state.connect.mqtt5
            if mqtt5 and packet.reason != DISCONNECT_WITH_WILL:
                out.append(
                    Violation(
                        "disconnect-without-will",
                        f"MQTT 5 DISCONNECT reason 0x{packet.reason:02x}, must be 0x04",
                    )
                )
            elif not mqtt5 and not state.ndeath_sent:
                out.append(Violation("disconnect-without-death", "no NDEATH before DISCONNECT"))
        elif state.role is Role.HOST and not state.offline_state_sent:
            out.append(Violation("disconnect-without-death", "no offline STATE before DISCONNECT"))

    def _record(self, state: ConnectionState, packet: str, violations: list[Violation]) -> None:
        if violations:
            client = state.connect.client_id if state.connect else ""
            finding = Finding(state.connection_id, client, packet, violations)
            self.findings.append(finding)
            self._on_record(finding.to_json())


def _state_json(payload: bytes) -> dict[str, Any] | None:
    try:
        value: Any = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(value, dict):
        return None
    fields: dict[str, Any] = value  # pyright: ignore[reportUnknownVariableType]
    online, stamp = fields.get("online"), fields.get("timestamp")
    if not isinstance(online, bool) or not isinstance(stamp, int) or isinstance(stamp, bool):
        return None
    return fields
