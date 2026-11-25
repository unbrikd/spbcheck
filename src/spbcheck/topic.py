"""Sparkplug B 3.0 topic namespace (spec section 4.1)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

NAMESPACE = "spBv1.0"


class MessageType(StrEnum):
    NBIRTH = "NBIRTH"
    NDEATH = "NDEATH"
    DBIRTH = "DBIRTH"
    DDEATH = "DDEATH"
    NDATA = "NDATA"
    DDATA = "DDATA"
    NCMD = "NCMD"
    DCMD = "DCMD"
    STATE = "STATE"


DEVICE_TYPES = frozenset(
    {MessageType.DBIRTH, MessageType.DDEATH, MessageType.DDATA, MessageType.DCMD}
)
NODE_TYPES = frozenset(
    {MessageType.NBIRTH, MessageType.NDEATH, MessageType.NDATA, MessageType.NCMD}
)
#: Messages that carry the node's seq number (all except commands, NDEATH and STATE).
SEQUENCED_TYPES = frozenset(
    {
        MessageType.NBIRTH,
        MessageType.NDATA,
        MessageType.DBIRTH,
        MessageType.DDATA,
        MessageType.DDEATH,
    }
)


class TopicError(ValueError):
    """The topic is not a valid Sparkplug B 3.0 topic."""


def check_segment(segment: str, what: str) -> str:
    if not segment:
        raise TopicError(f"{what} is empty")
    if any(char in segment for char in "/+#\0"):
        raise TopicError(f"{what} {segment!r} contains '/', '+', '#' or NUL")
    return segment


@dataclass(frozen=True)
class Topic:
    message_type: MessageType
    group: str | None = None
    node: str | None = None
    device: str | None = None
    host_id: str | None = None

    def __post_init__(self) -> None:
        if self.message_type is MessageType.STATE:
            check_segment(self.host_id or "", "host id")
            if self.group or self.node or self.device:
                raise TopicError("STATE topics carry only a host id")
            return
        check_segment(self.group or "", "group id")
        check_segment(self.node or "", "edge node id")
        if self.message_type in DEVICE_TYPES:
            check_segment(self.device or "", "device id")
        elif self.device is not None:
            raise TopicError(f"{self.message_type} topics have no device id")

    @property
    def node_key(self) -> tuple[str, str]:
        if self.group is None or self.node is None:
            raise TopicError("STATE topics have no node")
        return (self.group, self.node)

    def __str__(self) -> str:
        if self.message_type is MessageType.STATE:
            return f"{NAMESPACE}/STATE/{self.host_id}"
        parts = [NAMESPACE, self.group, self.message_type.value, self.node]
        if self.device is not None:
            parts.append(self.device)
        return "/".join(str(part) for part in parts)

    @staticmethod
    def parse(text: str) -> Topic:
        parts = text.split("/")
        if len(parts) < 3 or parts[0] != NAMESPACE:
            raise TopicError(f"{text!r} is not in the {NAMESPACE} namespace")
        if parts[1] == "STATE":
            if len(parts) != 3:
                raise TopicError(f"STATE topic {text!r} must have three levels")
            return Topic(MessageType.STATE, host_id=parts[2])
        if len(parts) < 4:
            raise TopicError(f"{text!r} is too short")
        try:
            message_type = MessageType(parts[2])
        except ValueError:
            raise TopicError(f"unknown message type {parts[2]!r}") from None
        expected = 5 if message_type in DEVICE_TYPES else 4
        if len(parts) != expected:
            raise TopicError(f"{message_type} topic {text!r} must have {expected} levels")
        return Topic(
            message_type,
            group=parts[1],
            node=parts[3],
            device=parts[4] if expected == 5 else None,
        )
