"""Minimal MQTT 3.1.1 / 5.0 packet framing and parsing for the tap.

Only the packets that Sparkplug rules talk about are decoded (CONNECT, CONNACK,
PUBLISH, SUBSCRIBE, SUBACK, DISCONNECT); every other packet is framed and passed on
as `Other`. Parsing never changes the bytes: the tap forwards the original stream.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field

CONNECT, CONNACK, PUBLISH, SUBSCRIBE, SUBACK, DISCONNECT = 1, 2, 3, 8, 9, 14
#: Names of the packet types parsed as `Other`, for the tap's packet log.
OTHER_NAMES = {
    4: "PUBACK",
    5: "PUBREC",
    6: "PUBREL",
    7: "PUBCOMP",
    10: "UNSUBSCRIBE",
    11: "UNSUBACK",
    12: "PINGREQ",
    13: "PINGRESP",
    15: "AUTH",
}

#: MQTT 5 reason code "Disconnect with Will Message".
DISCONNECT_WITH_WILL = 0x04


class PacketError(ValueError):
    """The byte stream is not valid MQTT."""


@dataclass(frozen=True)
class Will:
    topic: str
    payload: bytes
    qos: int
    retain: bool


@dataclass(frozen=True)
class Connect:
    protocol_level: int  # 4 = MQTT 3.1.1, 5 = MQTT 5.0
    clean: bool  # Clean Session (3.1.1) or Clean Start (5.0)
    client_id: str
    will: Will | None
    session_expiry: int = 0  # MQTT 5 only; absent means 0

    @property
    def mqtt5(self) -> bool:
        return self.protocol_level == 5


@dataclass(frozen=True)
class Connack:
    success: bool


@dataclass(frozen=True)
class Publish:
    topic: str
    payload: bytes
    qos: int
    retain: bool
    topic_alias: int | None = None


@dataclass(frozen=True)
class Subscribe:
    filters: tuple[tuple[str, int], ...]  # (topic filter, requested QoS)
    packet_id: int = 0


@dataclass(frozen=True)
class Suback:
    packet_id: int
    reasons: tuple[int, ...]  # granted QoS, or 0x80 and up for a refusal


@dataclass(frozen=True)
class Disconnect:
    reason: int = 0


@dataclass(frozen=True)
class Other:
    packet_type: int


Packet = Connect | Connack | Publish | Subscribe | Suback | Disconnect | Other

# MQTT 5 property id -> value kind.
_BYTE, _TWO, _FOUR, _VARINT, _STRING, _BINARY, _PAIR = range(7)
_PROPERTIES: dict[int, int] = {
    0x01: _BYTE, 0x02: _FOUR, 0x03: _STRING, 0x08: _STRING, 0x09: _BINARY, 0x0B: _VARINT,
    0x11: _FOUR, 0x12: _STRING, 0x13: _TWO, 0x15: _STRING, 0x16: _BINARY, 0x17: _BYTE,
    0x18: _FOUR, 0x19: _BYTE, 0x1A: _STRING, 0x1C: _STRING, 0x1F: _STRING, 0x21: _TWO,
    0x22: _TWO, 0x23: _TWO, 0x24: _BYTE, 0x25: _BYTE, 0x26: _PAIR, 0x27: _FOUR,
    0x28: _BYTE, 0x29: _BYTE, 0x2A: _BYTE,
}  # fmt: skip


class _Reader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def take(self, size: int) -> bytes:
        if self.pos + size > len(self.data):
            raise PacketError("packet is truncated")
        chunk = self.data[self.pos : self.pos + size]
        self.pos += size
        return chunk

    def byte(self) -> int:
        return self.take(1)[0]

    def two(self) -> int:
        return int(struct.unpack(">H", self.take(2))[0])

    def four(self) -> int:
        return int(struct.unpack(">I", self.take(4))[0])

    def varint(self) -> int:
        value, shift = 0, 0
        for _ in range(4):
            byte = self.byte()
            value |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return value
            shift += 7
        raise PacketError("variable byte integer is too long")

    def binary(self) -> bytes:
        return self.take(self.two())

    def string(self) -> str:
        try:
            return self.binary().decode("utf-8")
        except UnicodeDecodeError as error:
            raise PacketError(f"string is not UTF-8: {error}") from error

    def rest(self) -> bytes:
        return self.take(len(self.data) - self.pos)

    def properties(self) -> dict[int, object]:
        end = self.varint()
        end += self.pos
        found: dict[int, object] = {}
        while self.pos < end:
            key = self.varint()
            kind = _PROPERTIES.get(key)
            if kind is None:
                raise PacketError(f"unknown MQTT 5 property 0x{key:02x}")
            readers = {
                _BYTE: self.byte,
                _TWO: self.two,
                _FOUR: self.four,
                _VARINT: self.varint,
                _STRING: self.string,
                _BINARY: self.binary,
                _PAIR: lambda: (self.string(), self.string()),
            }
            found[key] = readers[kind]()
        if self.pos != end:
            raise PacketError("properties overrun their length")
        return found


def frame(buffer: bytearray) -> tuple[int, int, bytes] | None:
    """Remove and return one complete (type, flags, body) from `buffer`, or None."""
    if len(buffer) < 2:
        return None
    length, shift, index = 0, 0, 1
    while True:
        if index >= len(buffer):
            return None
        byte = buffer[index]
        length |= (byte & 0x7F) << shift
        index += 1
        if not byte & 0x80:
            break
        shift += 7
        if index > 4:
            raise PacketError("remaining length is too long")
    if len(buffer) < index + length:
        return None
    header = buffer[0]
    body = bytes(buffer[index : index + length])
    del buffer[: index + length]
    return header >> 4, header & 0x0F, body


def parse(packet_type: int, flags: int, body: bytes, mqtt5: bool) -> Packet:
    """Decode one packet body. `mqtt5` comes from the connection's CONNECT."""
    reader = _Reader(body)
    if packet_type == CONNECT:
        return _connect(reader)
    if packet_type == CONNACK:
        reader.byte()
        return Connack(success=reader.byte() == 0)
    if packet_type == PUBLISH:
        qos = (flags >> 1) & 0x03
        topic = reader.string()
        if qos:
            reader.two()
        alias = None
        if mqtt5:
            alias_value = reader.properties().get(0x23)
            alias = int(alias_value) if isinstance(alias_value, int) else None
        return Publish(topic, reader.rest(), qos, bool(flags & 0x01), alias)
    if packet_type == SUBSCRIBE:
        packet_id = reader.two()
        if mqtt5:
            reader.properties()
        filters: list[tuple[str, int]] = []
        while reader.pos < len(body):
            name = reader.string()
            filters.append((name, reader.byte() & 0x03))
        return Subscribe(tuple(filters), packet_id)
    if packet_type == SUBACK:
        packet_id = reader.two()
        if mqtt5:
            reader.properties()
        return Suback(packet_id, tuple(reader.rest()))
    if packet_type == DISCONNECT:
        return Disconnect(reader.byte() if mqtt5 and body else 0)
    return Other(packet_type)


def _connect(reader: _Reader) -> Connect:
    name = reader.string()
    level = reader.byte()
    if name != "MQTT" or level not in (4, 5):
        raise PacketError(f"unsupported protocol {name!r} level {level}")
    flags = reader.byte()
    reader.two()  # keep alive
    expiry = 0
    if level == 5:
        value = reader.properties().get(0x11, 0)
        expiry = int(value) if isinstance(value, int) else 0
    client_id = reader.string()
    will = None
    if flags & 0x04:
        if level == 5:
            reader.properties()
        topic = reader.string()
        payload = reader.binary()
        will = Will(topic, payload, (flags >> 3) & 0x03, bool(flags & 0x20))
    return Connect(level, bool(flags & 0x02), client_id, will, expiry)


@dataclass
class Stream:
    """Frames and parses one direction of one connection."""

    buffer: bytearray = field(default_factory=bytearray)
    mqtt5: bool = False

    def feed(self, data: bytes) -> list[Packet]:
        self.buffer.extend(data)
        packets: list[Packet] = []
        while (item := frame(self.buffer)) is not None:
            packet = parse(*item, mqtt5=self.mqtt5)
            if isinstance(packet, Connect):
                self.mqtt5 = packet.mqtt5
            packets.append(packet)
        return packets
