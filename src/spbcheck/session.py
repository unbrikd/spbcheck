"""Pure Sparkplug B 3.0 session tracker used by the reference Host and by tests.

It takes received messages and reports protocol violations and the Host
actions they require. It has no MQTT or clock dependencies, so tests can feed
it exact message sequences.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from spbcheck.codec import (
    PROPERTY_TYPES,
    CodecError,
    DataType,
    DecodeLimits,
    Metric,
    Payload,
    Typed,
    Value,
    decode,
    payload_to_json,
)
from spbcheck.codes import CODES, Severity
from spbcheck.topic import DEVICE_TYPES, SEQUENCED_TYPES, MessageType, Topic, TopicError

__all__ = ["Check", "Message", "Observation", "SessionTracker", "Severity", "Violation"]

BDSEQ = "bdSeq"
REBIRTH = "Node Control/Rebirth"
QUALITY = "Quality"
QUALITY_CODES = frozenset({0, 192, 500})
QOS0_TYPES = frozenset(
    {
        MessageType.NBIRTH,
        MessageType.DBIRTH,
        MessageType.NDATA,
        MessageType.DDATA,
        MessageType.DDEATH,
        MessageType.NCMD,
        MessageType.DCMD,
    }
)
#: A payload timestamp further than this from the receive time is not UTC (time zones
#: are at least 15 minutes apart; a correct clock is far closer).
UTC_TOLERANCE_MS = 10 * 60 * 1000
#: DATA already in flight when a rebirth request is sent may still arrive.
REBIRTH_GRACE_NS = 1_000_000_000
DATA_TYPES = frozenset({MessageType.NDATA, MessageType.DDATA})
BIRTH_TYPES = frozenset({MessageType.NBIRTH, MessageType.DBIRTH})


@dataclass(frozen=True)
class Violation:
    """A rule broken by one message. Severity comes from the code registry."""

    code: str
    detail: str

    def __post_init__(self) -> None:
        if self.code not in CODES:
            raise KeyError(f"violation code {self.code!r} is not in spbcheck.codes")

    @property
    def severity(self) -> Severity:
        return CODES[self.code].severity


@dataclass(frozen=True)
class Message:
    topic: str
    payload: bytes
    qos: int = 0
    retain: bool = False
    received_ns: int = 0
    #: True when the subscription used MQTT 5 retain-as-published, so `retain` is the
    #: publisher's flag even for live messages (MQTT 3.1.1 clears it on live delivery).
    retain_as_published: bool = False


@dataclass
class Observation:
    """What the tracker concluded about one message."""

    message: Message
    topic: Topic | None = None
    payload: Payload | None = None
    state: dict[str, Any] | None = None
    violations: list[Violation] = field(default_factory=list[Violation])
    request_rebirth: tuple[str, str] | None = None
    #: Keys a plugin's check adds to the JSON record. The tracker's own keys win a clash.
    extra: dict[str, Any] = field(default_factory=dict[str, Any])

    def to_json(self) -> dict[str, Any]:
        record: dict[str, Any] = {
            "received_ns": self.message.received_ns,
            "topic": self.message.topic,
            "qos": self.message.qos,
            "retain": self.message.retain,
        }
        if self.payload is not None:
            record["payload"] = payload_to_json(self.payload)
        if self.state is not None:
            record["state"] = self.state
        if self.violations:
            record["violations"] = [
                {"code": v.code, "severity": v.severity.value, "detail": v.detail}
                for v in self.violations
            ]
        if self.request_rebirth is not None:
            record["request_rebirth"] = list(self.request_rebirth)
        for key, value in self.extra.items():
            record.setdefault(key, value)
        return record


@dataclass
class MetricInfo:
    name: str
    datatype: DataType
    alias: int | None


@dataclass
class DeviceSession:
    metrics: dict[str, MetricInfo] = field(default_factory=dict[str, MetricInfo])
    online: bool = True


@dataclass
class NodeSession:
    templates: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    online: bool = False
    bdseq: int | None = None
    last_seq: int | None = None
    metrics: dict[str, MetricInfo] = field(default_factory=dict[str, MetricInfo])
    aliases: dict[int, tuple[str | None, str]] = field(
        default_factory=dict[int, tuple[str | None, str]]
    )
    devices: dict[str, DeviceSession] = field(default_factory=dict[str, DeviceSession])
    births: int = 0
    rebirth_requested: bool = False
    uses_aliases: bool = False
    unborn_data_devices: set[str] = field(default_factory=set[str])
    dead_bdseq: int | None = None
    rebirth_pending_ns: int | None = None
    pending_dbirths: set[str] = field(default_factory=set[str])
    #: The observer lost its own connection while this node was online: its state is
    #: unknown until its next NBIRTH or NDEATH, and the node is not to blame for gaps.
    unknown: bool = False


def _metric(payload: Payload, name: str) -> Metric | None:
    return next((m for m in payload.metrics if m.name == name), None)


class Check:
    """A plugin's own checks, on top of the Sparkplug rules. The tracker calls each hook
    after its own checks of that step. Override the hooks you need. Report with
    `result.violations.append(Violation(code, detail))`, using codes your plugin
    registers, and add JSON to the message's record with `result.extra`.

    The tracker makes no copy: keep your own state in the check, keyed by
    `topic.node_key` where it is per node.
    """

    def birth(self, result: Observation, topic: Topic, payload: Payload) -> None:
        """An NBIRTH or DBIRTH, once the tracker has taken in its metrics."""

    def command(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        """An NCMD or DCMD, before the tracker checks its metrics against the births in
        `session`."""

    def data_metric(self, result: Observation, topic: Topic, metric: Metric, name: str) -> None:
        """One metric of an NDATA or DDATA that its birth declares. `name` is the birth's
        name for it, since the metric may carry only an alias."""


class SessionTracker:
    """Follows every Edge Node seen on the broker, as a Sparkplug Host must.

    With `limits`, a payload over one is reported as `payload-over-limit`, a warning, and
    still checked: it is valid Sparkplug. `checks` add a plugin's own checks (see `Check`).
    """

    def __init__(self, limits: DecodeLimits | None = None, checks: Sequence[Check] = ()) -> None:
        self.nodes: dict[tuple[str, str], NodeSession] = {}
        self.states: dict[str, dict[str, Any]] = {}
        self._ids: dict[str, str] = {}
        self.limits = limits
        self.checks = tuple(checks)

    def _run_checks(self, result: Observation, hook: str, *args: Any) -> None:
        """Runs one hook of every plugin check. A check that fails, or adds JSON it cannot
        encode, is reported as `check-failed` and does not stop the Host."""
        for check in self.checks:
            where = f"{type(check).__name__}.{hook}"
            try:
                getattr(check, hook)(result, *args)
            except Exception as error:
                result.violations.append(Violation("check-failed", f"{where}: {error!r}"))
            for key, value in list(result.extra.items()):
                try:
                    json.dumps(value)
                except (TypeError, ValueError) as error:
                    del result.extra[key]
                    result.violations.append(Violation("check-failed", f"{where}: {key}: {error}"))

    def node(self, group: str, node: str) -> NodeSession:
        return self.nodes.setdefault((group, node), NodeSession())

    def reconnected(self) -> None:
        """The observer's own connection dropped and is back. Whatever a node did meanwhile
        (died, re-birthed with any bdSeq, published) went unseen, so every session becomes
        unknown, offline ones too: its next birth or death is taken as is, and its data asks
        for a rebirth without blaming the node. A rebirth it then ignores is still reported."""
        for session in self.nodes.values():
            session.online = False
            session.unknown = True
            session.dead_bdseq = None
            session.last_seq = None
            session.rebirth_requested = False
            session.rebirth_pending_ns = None
            session.pending_dbirths = set()
            session.unborn_data_devices = set()
            for device in session.devices.values():
                device.online = False

    def observe(self, message: Message) -> Observation:
        result = Observation(message)
        try:
            topic = Topic.parse(message.topic)
        except TopicError as error:
            result.violations.append(Violation("topic-invalid", str(error)))
            return result
        result.topic = topic
        if topic.message_type is MessageType.STATE:
            self._state(result)
            return result
        session = self.node(*topic.node_key)
        self._case_check(result, topic)
        aliases = self._alias_types(session, topic)
        # DATA before its birth: the order is the fault, and its seq still counts.
        untyped = topic.message_type in DATA_TYPES and self._unborn(session, topic)
        over: CodecError | None = None
        try:
            payload = decode(message.payload, aliases, self.limits, untyped)
        except CodecError as error:
            # Over a limit is still valid Sparkplug: decode again without the limits.
            try:
                if self.limits is None:
                    raise
                over = error
                payload = decode(message.payload, aliases, untyped=untyped)
            except CodecError as invalid:
                result.violations.append(Violation("payload-invalid", str(invalid)))
                # A command comes from a Host, not from the node: a bad one is no reason to
                # ask the node for a rebirth.
                if topic.message_type not in (MessageType.NCMD, MessageType.DCMD):
                    self._rebirth(result, session, topic)
                return result
        if over is not None:
            result.violations.append(Violation("payload-over-limit", str(over)))
        result.payload = payload
        if message.retain:
            result.violations.append(
                Violation("retained", f"{topic.message_type} must not be retained")
            )
        if topic.message_type in QOS0_TYPES and message.qos != 0:
            result.violations.append(
                Violation("qos-nonzero", f"{topic.message_type} must use QoS 0, got {message.qos}")
            )
        self._properties(result, topic, payload)
        handler = {
            MessageType.NBIRTH: self._nbirth,
            MessageType.NDEATH: self._ndeath,
            MessageType.DBIRTH: self._dbirth,
            MessageType.DDEATH: self._ddeath,
            MessageType.NDATA: self._data,
            MessageType.DDATA: self._data,
            MessageType.NCMD: self._command,
            MessageType.DCMD: self._command,
        }[topic.message_type]
        handler(result, session, topic, payload)
        return result

    # -- helpers ---------------------------------------------------------

    def _case_check(self, result: Observation, topic: Topic) -> None:
        """Ids that differ only by case: Sparkplug says they SHOULD NOT exist."""
        parts = [topic.group or "", topic.node or ""]
        if topic.device:
            parts.append(topic.device)
        for depth in range(1, len(parts) + 1):
            exact = "/".join(parts[:depth])
            seen = self._ids.setdefault(exact.lower(), exact)
            if seen != exact:
                result.violations.append(Violation("id-case-collision", f"{exact!r} vs {seen!r}"))
                return

    @staticmethod
    def _properties(result: Observation, topic: Topic, payload: Payload) -> None:
        birth = topic.message_type in BIRTH_TYPES
        for metric in payload.metrics:
            label = metric.name or str(metric.alias)
            for path, kind, field_name in metric.property_wire:
                if (kind is None and birth) or (kind is not None and kind not in PROPERTY_TYPES):
                    result.violations.append(
                        Violation("property-type-invalid", f"{label} property {path}: type {kind}")
                    )
                if path == QUALITY:
                    value = metric.properties.get(path)
                    value = value.value if isinstance(value, Typed) else value
                    if (
                        kind != DataType.INT32
                        or field_name != "int_value"
                        or value not in QUALITY_CODES
                    ):
                        result.violations.append(
                            Violation(
                                "quality-invalid",
                                f"{label} Quality is type {kind} {field_name}={value!r}",
                            )
                        )

    @staticmethod
    def _order(result: Observation, payload: Payload) -> None:
        last: int | None = None
        for metric in payload.metrics:
            if metric.is_historical or metric.timestamp is None:
                continue
            if last is not None and metric.timestamp < last:
                result.violations.append(
                    Violation(
                        "metric-order",
                        f"{metric.name or metric.alias} at {metric.timestamp} after {last}",
                    )
                )
                return
            last = metric.timestamp

    @staticmethod
    def _alias_types(session: NodeSession, topic: Topic) -> dict[int | str, DataType]:
        """Birth types by alias and by name, for messages that omit datatypes."""
        if topic.message_type in (MessageType.NBIRTH, MessageType.DBIRTH):
            return {}
        # NDEATH carries only bdSeq, an Int64 per the spec, often without a datatype.
        types: dict[int | str, DataType] = {BDSEQ: DataType.INT64}
        for alias, (device, name) in session.aliases.items():
            metrics = (
                session.metrics
                if device is None
                else session.devices.get(device, DeviceSession()).metrics
            )
            info = metrics.get(name)
            if info is not None and info.alias == alias:
                types[alias] = info.datatype
        catalog = (
            session.metrics
            if topic.device is None
            else session.devices.get(topic.device, DeviceSession()).metrics
        )
        types.update({name: info.datatype for name, info in catalog.items()})
        return types

    def _rebirth(self, result: Observation, session: NodeSession, topic: Topic) -> None:
        if session.online and not session.rebirth_requested and topic.group and topic.node:
            session.rebirth_requested = True
            result.request_rebirth = (topic.group, topic.node)

    def _sequence(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        if topic.message_type not in SEQUENCED_TYPES:
            if payload.seq is not None:
                result.violations.append(
                    Violation("seq-unexpected", f"{topic.message_type} must not carry seq")
                )
            return
        if payload.seq is None or not 0 <= payload.seq <= 255:
            result.violations.append(
                Violation("seq-missing", f"{topic.message_type} needs seq 0..255")
            )
            self._rebirth(result, session, topic)
            return
        if topic.message_type is MessageType.NBIRTH:
            if payload.seq != 0:
                result.violations.append(
                    Violation("nbirth-seq-nonzero", f"NBIRTH seq is {payload.seq}")
                )
                self._rebirth(result, session, topic)
        elif session.last_seq is not None:
            expected = (session.last_seq + 1) % 256
            if payload.seq != expected:
                result.violations.append(
                    Violation("seq-gap", f"expected seq {expected}, got {payload.seq}")
                )
                self._rebirth(result, session, topic)
        session.last_seq = payload.seq

    @staticmethod
    def _utc(result: Observation, payload: Payload) -> None:
        received = result.message.received_ns // 1_000_000
        if not received:
            return
        if payload.timestamp is not None and abs(payload.timestamp - received) > UTC_TOLERANCE_MS:
            result.violations.append(
                Violation(
                    "timestamp-not-utc",
                    f"payload timestamp {payload.timestamp} is "
                    f"{(payload.timestamp - received) / 60000:+.0f} min from receipt",
                )
            )
            return
        for metric in payload.metrics:
            if metric.timestamp is not None and metric.timestamp - received > UTC_TOLERANCE_MS:
                result.violations.append(
                    Violation(
                        "timestamp-not-utc",
                        f"{metric.name or metric.alias} timestamp is in the future",
                    )
                )
                return

    @classmethod
    def _timestamps(cls, result: Observation, topic: Topic, payload: Payload) -> None:
        cls._utc(result, payload)
        if payload.timestamp is None and topic.message_type is not MessageType.NDEATH:
            result.violations.append(
                Violation("timestamp-missing", f"{topic.message_type} has no payload timestamp")
            )
        if topic.message_type in (
            MessageType.NBIRTH,
            MessageType.DBIRTH,
            MessageType.NDATA,
            MessageType.DDATA,
        ):
            missing = [m.name or str(m.alias) for m in payload.metrics if m.timestamp is None]
            if missing:
                result.violations.append(
                    Violation(
                        "metric-timestamp-missing",
                        f"metrics without timestamp: {', '.join(missing)}",
                    )
                )
            cls._order(result, payload)

    def _catalog(
        self,
        result: Observation,
        session: NodeSession,
        device: str | None,
        payload: Payload,
        aliases: dict[int, tuple[str | None, str]],
    ) -> dict[str, MetricInfo]:
        catalog: dict[str, MetricInfo] = {}
        if device is None:
            session.templates = {
                m.name.removeprefix("_types_/"): m.value
                for m in payload.metrics
                if m.name and isinstance(m.value, dict) and m.value.get("is_definition")
            }
        folded: dict[str, str] = {}
        for other in [session.metrics] if device is not None else []:
            folded.update({name.lower(): name for name in other})
        if payload.metrics and any(m.alias is not None for m in payload.metrics):
            session.uses_aliases = True
        for metric in payload.metrics:
            if not metric.name:
                result.violations.append(
                    Violation("birth-metric-unnamed", "birth metrics need a name")
                )
                continue
            if metric.datatype is None:
                result.violations.append(
                    Violation("birth-datatype-missing", f"{metric.name} has no datatype")
                )
                continue
            if metric.name in catalog:
                result.violations.append(Violation("birth-name-duplicate", metric.name))
            elif folded.get(metric.name.lower(), metric.name) != metric.name:
                result.violations.append(
                    Violation(
                        "metric-name-case-duplicate",
                        f"{metric.name} vs {folded[metric.name.lower()]}",
                    )
                )
            folded.setdefault(metric.name.lower(), metric.name)
            if metric.name == REBIRTH and metric.alias is not None:
                result.violations.append(Violation("rebirth-alias", f"alias {metric.alias}"))
            elif (
                metric.alias is None
                and session.uses_aliases
                and metric.name not in (BDSEQ, REBIRTH)
            ):
                result.violations.append(Violation("birth-alias-missing", metric.name))
            if metric.alias is not None:
                owner = aliases.get(metric.alias)
                if owner is not None and owner != (device, metric.name):
                    result.violations.append(
                        Violation(
                            "alias-duplicate", f"alias {metric.alias} reused by {metric.name}"
                        )
                    )
                elif owner is None:
                    aliases[metric.alias] = (device, metric.name)
            catalog[metric.name] = MetricInfo(metric.name, metric.datatype, metric.alias)
            self._template(result, session, metric.value, birth=True, node=device is None)
        return catalog

    @staticmethod
    def _template(
        result: Observation, session: NodeSession, value: Value, *, birth: bool, node: bool
    ) -> None:
        if not isinstance(value, dict) or "is_definition" not in value:
            return
        for member in value["metrics"]:
            if member.get("datatype") == "TEMPLATE":
                SessionTracker._template(
                    result, session, member.get("value"), birth=birth, node=False
                )
        if value["is_definition"]:
            if not birth or not node:
                result.violations.append(Violation("template-invalid", "definition outside NBIRTH"))
            return
        ref = value["template_ref"]
        definition = session.templates.get(ref)
        if definition is None:
            result.violations.append(Violation("template-invalid", f"unknown Template {ref}"))
            return
        for key in ("metrics", "parameters"):
            expected = {item["name"]: item.get("datatype") for item in definition.get(key, [])}
            supplied = {item["name"]: item.get("datatype") for item in value.get(key, [])}
            if not supplied.items() <= expected.items() or (
                birth and key == "metrics" and supplied != expected
            ):
                result.violations.append(
                    Violation("template-invalid", f"{ref}: {key} disagree with NBIRTH")
                )

    # -- handlers --------------------------------------------------------

    def _nbirth(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        self._timestamps(result, topic, payload)
        bdseq = _metric(payload, BDSEQ)
        if bdseq is None or bdseq.datatype is not DataType.INT64:
            result.violations.append(
                Violation("nbirth-bdseq-missing", "NBIRTH needs a bdSeq Int64")
            )
        value = bdseq.value if bdseq is not None and isinstance(bdseq.value, int) else None
        dead = session.dead_bdseq if not session.online else None
        if value is not None and dead is not None and value == dead:
            result.violations.append(
                Violation("bdseq-reused", f"bdSeq {value} was used by the session that died")
            )
        elif value is not None and dead is not None and value != (dead + 1) % 256:
            result.violations.append(
                Violation("bdseq-not-next", f"bdSeq {value} after a session that died with {dead}")
            )
        rebirth = _metric(payload, REBIRTH)
        if (
            rebirth is None
            or rebirth.datatype is not DataType.BOOLEAN
            or rebirth.value is not False
        ):
            result.violations.append(
                Violation("nbirth-rebirth-missing", f"NBIRTH needs {REBIRTH} Boolean false")
            )
        aliases: dict[int, tuple[str | None, str]] = {}
        previous_devices = session.devices if session.online else {}
        session.uses_aliases = False
        session.metrics = {}
        session.metrics = self._catalog(result, session, None, payload, aliases)
        session.aliases = aliases
        self._run_checks(result, "birth", topic, payload)
        session.devices = {}
        session.online = True
        session.unknown = False
        session.births += 1
        session.rebirth_requested = False
        session.bdseq = value
        session.last_seq = None
        session.unborn_data_devices = set()
        if session.rebirth_pending_ns is not None:
            # A requested rebirth must re-birth every device that was online.
            session.pending_dbirths = {d for d, dev in previous_devices.items() if dev.online}
        else:
            session.pending_dbirths = set()
        session.rebirth_pending_ns = None
        self._sequence(result, session, topic, payload)

    def _ndeath(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        self._sequence(result, session, topic, payload)
        bdseq = _metric(payload, BDSEQ)
        if bdseq is None or not isinstance(bdseq.value, int):
            result.violations.append(Violation("ndeath-bdseq-missing", "NDEATH needs bdSeq"))
            return
        extra = [m.name or str(m.alias) for m in payload.metrics if m is not bdseq]
        if extra:
            result.violations.append(Violation("ndeath-extra-metrics", ", ".join(extra)))
        value = bdseq.value
        if session.unknown:
            # The death of a session the observer may never have seen: take it as is.
            session.unknown = False
            session.dead_bdseq = value
            return
        dead = session.dead_bdseq if not session.online else None
        if dead is not None and value in (dead, (dead + 1) % 256):
            # Already dead: the same death again, or the Will of a later connection that
            # never reached NBIRTH (it took the next bdSeq).
            session.dead_bdseq = value
            return
        if dead is not None or (session.bdseq is not None and value != session.bdseq):
            # A stale Will from an older session: a Host must ignore it.
            result.violations.append(
                Violation(
                    "ndeath-stale",
                    f"NDEATH bdSeq {value} != NBIRTH bdSeq {session.bdseq}; ignored",
                )
            )
            return
        session.online = False
        session.dead_bdseq = value
        for device in session.devices.values():
            device.online = False

    def _dbirth(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        self._timestamps(result, topic, payload)
        if not session.online:
            if not session.unknown:  # else its NBIRTH may have come while we were away
                result.violations.append(Violation("dbirth-node-offline", "DBIRTH before NBIRTH"))
            return
        self._sequence(result, session, topic, payload)
        assert topic.device is not None
        if topic.device in session.unborn_data_devices:
            result.violations.append(
                Violation("dbirth-after-data", f"{topic.device} was born after DATA")
            )
            session.unborn_data_devices.discard(topic.device)
        session.pending_dbirths.discard(topic.device)
        aliases = dict(session.aliases)
        catalog = self._catalog(result, session, topic.device, payload, aliases)
        session.aliases = aliases
        session.devices[topic.device] = DeviceSession(catalog)
        self._run_checks(result, "birth", topic, payload)

    def _ddeath(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        if payload.timestamp is None:
            result.violations.append(Violation("timestamp-missing", "DDEATH has no timestamp"))
        self._sequence(result, session, topic, payload)
        assert topic.device is not None
        device = session.devices.get(topic.device)
        if device is None or not device.online:
            if not session.unknown:
                result.violations.append(
                    Violation("ddeath-unknown-device", f"{topic.device} is not online")
                )
            return
        device.online = False

    def _data(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        self._timestamps(result, topic, payload)
        if not session.online:
            if not session.unknown:
                result.violations.append(
                    Violation("data-node-offline", f"{topic.message_type} before NBIRTH")
                )
            else:
                self._rebirth_actions(result, session, topic)
            self._rebirth_offline(result, session, topic)
            return
        self._sequence(result, session, topic, payload)
        self._rebirth_actions(result, session, topic)
        if not payload.metrics:
            result.violations.append(Violation("data-empty", f"{topic.message_type} is empty"))
        if self._unborn(session, topic):
            if topic.device is not None and topic.device not in session.devices:
                session.unborn_data_devices.add(topic.device)
            result.violations.append(
                Violation("data-device-offline", f"DDATA before DBIRTH for {topic.device}")
            )
            self._rebirth(result, session, topic)
            return
        catalog = session.metrics if topic.device is None else session.devices[topic.device].metrics
        by_alias = {info.alias: info for info in catalog.values() if info.alias is not None}
        for metric in payload.metrics:
            if self._data_metric_form(result, metric, catalog):
                continue
            info = (
                catalog.get(metric.name)
                if metric.name
                else by_alias.get(-1 if metric.alias is None else metric.alias)
            )
            if info is None:
                result.violations.append(
                    Violation(
                        "metric-unknown", f"{metric.name or metric.alias} is not in the birth"
                    )
                )
                self._rebirth(result, session, topic)
                continue
            if metric.datatype is not None and metric.datatype is not info.datatype:
                result.violations.append(
                    Violation(
                        "metric-datatype-mismatch",
                        f"{info.name} is {metric.datatype.name}, birth said {info.datatype.name}",
                    )
                )
            self._template(result, session, metric.value, birth=False, node=topic.device is None)
            self._run_checks(result, "data_metric", topic, metric, info.name)

    @staticmethod
    def _rebirth_actions(result: Observation, session: NodeSession, topic: Topic) -> None:
        since = session.rebirth_pending_ns
        received = result.message.received_ns
        if since is not None and (not received or received - since > REBIRTH_GRACE_NS):
            result.violations.append(
                Violation("rebirth-data-after-request", f"{topic.message_type} before the NBIRTH")
            )
            session.rebirth_pending_ns = None  # report once per request
        if session.pending_dbirths:
            result.violations.append(
                Violation(
                    "rebirth-incomplete",
                    f"{topic.message_type} before DBIRTH of "
                    + ", ".join(sorted(session.pending_dbirths)),
                )
            )
            session.pending_dbirths = set()

    @staticmethod
    def _data_metric_form(
        result: Observation, metric: Metric, catalog: dict[str, MetricInfo]
    ) -> bool:
        """Name/alias/datatype form of a DATA or CMD metric. True if it cannot be resolved."""
        label = metric.name or str(metric.alias)
        if not metric.name and metric.alias is None:
            result.violations.append(Violation("metric-unnamed", "metric has no name or alias"))
            return True
        if metric.name:
            info = catalog.get(metric.name)
            if info is not None and info.alias is not None:
                result.violations.append(
                    Violation("alias-name-in-data", f"{metric.name} has alias {info.alias}")
                )
        if metric.datatype_on_wire:
            result.violations.append(Violation("data-datatype-present", label))
        return False

    @staticmethod
    def _unborn(session: NodeSession, topic: Topic) -> bool:
        """The node, or the device a DDATA names, has no live birth."""
        device = session.devices.get(topic.device) if topic.device is not None else None
        return not session.online or (
            topic.device is not None and (device is None or not device.online)
        )

    def _rebirth_offline(self, result: Observation, session: NodeSession, topic: Topic) -> None:
        # Data from an unknown node: request a birth once.
        if not session.rebirth_requested and topic.group and topic.node:
            session.rebirth_requested = True
            result.request_rebirth = (topic.group, topic.node)

    def _command(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        if payload.timestamp is None:
            result.violations.append(
                Violation("timestamp-missing", f"{topic.message_type} has no timestamp")
            )
        self._utc(result, payload)
        if payload.seq is not None:
            result.violations.append(
                Violation("seq-unexpected", f"{topic.message_type} must not carry seq")
            )
        if not payload.metrics:
            result.violations.append(Violation("command-empty", f"{topic.message_type} is empty"))
        self._run_checks(result, "command", session, topic, payload)
        catalog: dict[str, MetricInfo] | None = session.metrics if session.online else None
        if topic.message_type in DEVICE_TYPES:
            device = session.devices.get(topic.device or "")
            if device is None:
                result.violations.append(
                    Violation("command-unknown-device", f"{topic.device} has no DBIRTH")
                )
            catalog = device.metrics if device is not None else None
        for metric in payload.metrics:
            if metric.name == REBIRTH:
                if (
                    topic.message_type is not MessageType.NCMD
                    or metric.datatype not in (None, DataType.BOOLEAN)
                    or metric.value is not True
                ):
                    result.violations.append(
                        Violation(
                            "rebirth-command-invalid",
                            f"{topic.message_type} {REBIRTH}={metric.value!r}",
                        )
                    )
                elif (session.online or session.unknown) and session.rebirth_pending_ns is None:
                    session.rebirth_pending_ns = result.message.received_ns
                continue
            if catalog is None:
                continue
            if self._data_metric_form(result, metric, catalog):
                continue
            by_alias = {i.alias: i for i in catalog.values() if i.alias is not None}
            info = (
                catalog.get(metric.name)
                if metric.name
                else by_alias.get(-1 if metric.alias is None else metric.alias)
            )
            if info is None:
                owner = self._owner(session, metric)
                if owner is not None and owner != topic.device:
                    where = "the node" if owner == "" else f"device {owner}"
                    result.violations.append(
                        Violation(
                            "command-verb-wrong",
                            f"{topic.message_type} writes {metric.name or metric.alias} of {where}",
                        )
                    )
                    continue
                result.violations.append(
                    Violation("command-metric-unknown", f"{metric.name or metric.alias}")
                )
            elif metric.datatype is not None and metric.datatype is not info.datatype:
                result.violations.append(
                    Violation(
                        "command-datatype-mismatch",
                        f"{info.name} is {metric.datatype.name}, birth said {info.datatype.name}",
                    )
                )

    @staticmethod
    def _owner(session: NodeSession, metric: Metric) -> str | None:
        """Which birth declares this metric: "" for the node, a device id, or None."""
        if metric.alias is not None and metric.alias in session.aliases:
            return session.aliases[metric.alias][0] or ""
        if metric.name in session.metrics:
            return ""
        for device_id, device in session.devices.items():
            if metric.name in device.metrics:
                return device_id
        return None

    def _state(self, result: Observation) -> None:
        assert result.topic is not None
        assert result.topic.host_id is not None
        message = result.message
        try:
            state: Any = json.loads(message.payload.decode())
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            result.violations.append(Violation("state-invalid", f"STATE is not JSON: {error}"))
            return
        fields: dict[str, Any] = state if isinstance(state, dict) else {}  # type: ignore[assignment]
        online, stamp = fields.get("online"), fields.get("timestamp")
        if not isinstance(online, bool) or not isinstance(stamp, int) or isinstance(stamp, bool):
            result.violations.append(
                Violation("state-invalid", 'STATE must be {"online": bool, "timestamp": int}')
            )
            return
        typed: dict[str, Any] = dict(fields)
        result.state = typed
        # MQTT 3.1.1 sets the retain flag only on messages replayed at subscribe
        # time, so live STATE arrives with retain=0; only QoS can be checked here.
        if message.qos != 1:
            result.violations.append(Violation("state-qos", "STATE must be published with QoS 1"))
        if message.retain_as_published and not message.retain:
            result.violations.append(Violation("state-not-retained", "STATE must be retained"))
        previous = self.states.get(result.topic.host_id)
        if previous is not None and typed["timestamp"] < previous["timestamp"]:
            result.violations.append(Violation("state-stale", "STATE timestamp went backwards"))
        self.states[result.topic.host_id] = typed
