"""Reference Primary Host and passive recorder."""

from __future__ import annotations

import json
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import IO

from spbcheck.codec import (
    CodecError,
    DataType,
    DecodeLimits,
    Metric,
    Payload,
    Value,
    decode,
    encode,
)
from spbcheck.mqtt import Broker, Connection, Will, reconnect
from spbcheck.session import (
    REBIRTH,
    Check,
    DeviceSession,
    Message,
    MetricInfo,
    Observation,
    SessionTracker,
)
from spbcheck.topic import NAMESPACE, MessageType, Topic

#: A commanded metric: its name, or its alias (an int).
Key = str | int


@dataclass(frozen=True)
class Target:
    """One written metric as the Edge Node's DATA will carry it, and the value it wrote."""

    name: str | None
    alias: int | None
    datatype: DataType
    value: Value


@dataclass(frozen=True)
class Command:
    """A write the Host sent; `mark` is the number of observations before it."""

    topic: Topic
    targets: tuple[Target, ...]
    mark: int


def state_payload(online: bool, timestamp_ms: int) -> bytes:
    return json.dumps({"online": online, "timestamp": timestamp_ms}, separators=(",", ":")).encode()


def _stderr(text: str) -> None:
    print(text, file=sys.stderr, flush=True)


def rebirth_command(timestamp_ms: int) -> bytes:
    return encode(
        Payload(
            timestamp=timestamp_ms,
            metrics=[
                Metric(name=REBIRTH, datatype=DataType.BOOLEAN, value=True, timestamp=timestamp_ms)
            ],
        )
    )


def datatypes_of(targets: Sequence[Target]) -> dict[int | str, DataType]:
    """Datatypes by name and alias, to decode messages that carry none."""
    types: dict[int | str, DataType] = {}
    for target in targets:
        types.update({k: target.datatype for k in (target.name, target.alias) if k is not None})
    return types


class Host:
    """Follows Edge Nodes and records every message with its violations.

    With `host_id` it acts as a Sparkplug 3.0 Primary Host: retained QoS1
    offline STATE Will, online STATE after SUBACK, and rebirth requests when the
    session tracker detects a gap. Without `host_id` it only records (sniffer).

    When its connection drops it reconnects (every second until the broker is back):
    a Primary Host with a new STATE timestamp, Will and online STATE. What the nodes did
    meanwhile went unseen, so the tracker treats them as unknown until they re-birth.
    """

    def __init__(
        self,
        broker: Broker,
        host_id: str | None = None,
        groups: tuple[str, ...] = ("+",),
        request_rebirth: bool = True,
        sink: IO[str] | None = None,
        on_observation: Callable[[Observation], None] | None = None,
        log: Callable[[str], None] = _stderr,
        limits: DecodeLimits | None = None,
        checks: Sequence[Check] = (),
    ) -> None:
        """Connects with MQTT 5 and retain-as-published, so the retain rules can be
        checked on live traffic (MQTT 3.1.1 clears the flag on live delivery). With
        `limits`, a payload over one is reported as `payload-over-limit`. `checks` add a
        plugin's own checks."""
        self.host_id = host_id
        self.groups = groups
        self.request_rebirth = request_rebirth and host_id is not None
        self.tracker = SessionTracker(limits, checks)
        self.observations: list[Observation] = []
        self._sink = sink
        self._callback = on_observation
        self._lock = threading.Condition()
        self._broker = broker
        self._log = log
        self._client_id = f"spbcheck-host-{host_id}" if host_id else None
        self._connection = self._new_connection()
        self.connect_ms = 0
        self._stopping = False
        self._reconnecting = False

    def _new_connection(self) -> Connection:
        connection = Connection(self._broker, client_id=self._client_id, mqtt5=True)
        connection.on_message(self._receive)
        connection.on_lost(lambda: self._lost(connection))
        return connection

    def start(self) -> None:
        filters = [f"{NAMESPACE}/{group}/#" for group in self.groups]
        if self.host_id is None:
            self._connection.connect()
            self._connection.subscribe(*filters, f"{NAMESPACE}/STATE/+")
            return
        state_topic = str(Topic(MessageType.STATE, host_id=self.host_id))
        self.connect_ms = time.time_ns() // 1_000_000
        will = Will(state_topic, state_payload(False, self.connect_ms), qos=1, retain=True)
        self._connection.connect(will)
        self._connection.subscribe(*filters, state_topic)
        self._connection.publish(
            state_topic, state_payload(True, self.connect_ms), qos=1, retain=True
        )

    def _lost(self, connection: Connection) -> None:
        """One reconnect loop at a time; it goes on until a connection stays up."""
        with self._lock:
            if self._stopping or self._reconnecting or connection is not self._connection:
                return
            self._reconnecting = True
        self._log("connection lost; reconnecting")
        while True:
            with self._lock:
                self.tracker.reconnected()
            reconnect(self._reopen, lambda: self._stopping, self._log)
            with self._lock:
                # A connection lost while this loop ran was ignored: check it is still up.
                if self._stopping or self._connection.connected:
                    self._reconnecting = False
                    break
        if not self._stopping:
            self._log("reconnected")

    def _reopen(self) -> None:
        connection = self._new_connection()
        self._connection = connection
        try:
            self.start()
        except Exception:
            connection.close(force=True)  # a half-open session must not linger
            raise
        if self._stopping:
            connection.close()  # stopped while it connected: no online STATE left behind

    def stop(self, crash: bool = False) -> None:
        """Stop. A clean stop publishes offline STATE; `crash=True` lets the Will do it."""
        self._stopping = True
        if self.host_id is not None and not crash and self._connection.connected:
            # A clean death carries the time of the disconnect, not the CONNECT's.
            topic = str(Topic(MessageType.STATE, host_id=self.host_id))
            self._connection.publish(
                topic, state_payload(False, time.time_ns() // 1_000_000), qos=1, retain=True
            )
        self._connection.close(force=crash)

    def _offline_about_me(self, message: Message) -> bool:
        if message.topic != str(Topic(MessageType.STATE, host_id=self.host_id)):
            return False
        try:
            fields = json.loads(message.payload)
        except ValueError:
            return False
        return isinstance(fields, dict) and fields.get("online") is False  # pyright: ignore[reportUnknownMemberType]

    def send(self, topic: str, payload: bytes, retain: bool = False) -> None:
        self._connection.publish(topic, payload, qos=0, retain=retain)

    def write(
        self,
        group: str,
        node: str,
        values: Mapping[Key, Value],
        device: str | None = None,
        *,
        datatypes: Mapping[Key, DataType] | None = None,
        by_name: bool = False,
        datatypes_on_wire: bool = False,
        timestamp: bool = True,
        seq: int | None = None,
        retain: bool = False,
        copies: int = 1,
    ) -> Command:
        """Write metrics of an Edge Node (NCMD) or of one of its devices (DCMD).

        Each key is a metric name or alias. Its datatype comes from the birth this Host
        saw, or from `datatypes`, which also overrides the birth (to send a wrong one). The
        default form is the one Sparkplug asks for: the birth's alias instead of the name
        when the node uses aliases, no datatype, a payload timestamp, no seq, QoS 0, not
        retained. The keyword options break those rules on purpose; `by_name` sends names,
        which a node without aliases expects. `copies` publishes the same payload that many
        times, as a broker that delivers a command again would.
        """
        kind = MessageType.NCMD if device is None else MessageType.DCMD
        topic = Topic(kind, group=group, node=node, device=device)
        now = time.time_ns() // 1_000_000
        with self._lock:
            targets = [
                self._target(group, node, device, key, (datatypes or {}).get(key), by_name)
                for key in values
            ]
        metrics = [
            Metric(
                name=target.name if target.alias is None or by_name else None,
                alias=None if by_name else target.alias,
                datatype=target.datatype,
                value=value,
                timestamp=now if timestamp else None,
            )
            for target, value in zip(targets, values.values(), strict=True)
        ]
        payload = Payload(timestamp=now if timestamp else None, seq=seq, metrics=metrics)
        data = encode(payload, strip_datatypes=not datatypes_on_wire)
        # The DATA that answers carries the value as the codec reads it back (Float rounds).
        written = decode(data, datatypes_of(targets)).metrics
        with self._lock:
            mark = len(self.observations)
        for _ in range(copies):
            self._connection.publish(str(topic), data, qos=0, retain=retain)
        return Command(
            topic,
            tuple(
                Target(t.name, t.alias, t.datatype, m.value)
                for t, m in zip(targets, written, strict=True)
            ),
            mark,
        )

    def _target(
        self,
        group: str,
        node: str,
        device: str | None,
        key: Key,
        datatype: DataType | None,
        by_name: bool,
    ) -> Target:
        """Name, alias and datatype of a commanded metric, from the birth when it is known."""
        session = self.tracker.nodes.get((group, node))
        info: MetricInfo | None = None
        if session is not None:
            catalog = (
                session.metrics
                if device is None
                else session.devices.get(device, DeviceSession()).metrics
            )
            if isinstance(key, str):
                info = catalog.get(key)
            else:
                owner = session.aliases.get(key)
                info = catalog.get(owner[1]) if owner and owner[0] == device else None
        name = info.name if info else (key if isinstance(key, str) else None)
        alias = info.alias if info else (key if isinstance(key, int) else None)
        if by_name and name is None:
            raise ValueError(f"alias {key} is not in a birth this Host saw: no name to send")
        datatype = datatype or (info.datatype if info else None)
        if datatype is None:
            raise ValueError(f"no datatype for {key!r}: no birth declares it; pass datatypes")
        return Target(name, alias, datatype, None)

    def wait_for_result(self, command: Command, timeout: float = 10.0) -> list[Observation]:
        """Wait until the NDATA/DDATA after `command` carried every value it wrote. A node
        may report them in one message or in several; returns those messages in order."""
        kind = {MessageType.NCMD: MessageType.NDATA, MessageType.DCMD: MessageType.DDATA}[
            command.topic.message_type
        ]
        types = datatypes_of(command.targets)

        def carried(item: Observation) -> list[Target]:
            topic = item.topic
            if (
                topic is None
                or topic.message_type is not kind
                or topic.node_key != command.topic.node_key
                or topic.device != command.topic.device
            ):
                return []
            try:
                metrics = decode(item.message.payload, types, untyped=True).metrics
            except CodecError:
                return []
            return [
                target
                for target in command.targets
                if any(
                    m.value == target.value
                    and (
                        (m.alias is not None and m.alias == target.alias)
                        or (m.name is not None and m.name == target.name)
                    )
                    for m in metrics
                )
            ]

        pending = list(command.targets)
        answers: list[Observation] = []
        deadline = time.monotonic() + timeout
        with self._lock:
            checked = command.mark
            while True:
                for item in self.observations[checked:]:
                    found = [t for t in carried(item) if t in pending]
                    if found:
                        answers.append(item)
                        pending = [t for t in pending if t not in found]
                    if not pending:
                        return answers
                checked = max(checked, len(self.observations))
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("no DATA carried the written values")
                self._lock.wait(remaining)

    def wait_for(
        self, predicate: Callable[[Observation], bool], timeout: float = 10.0
    ) -> Observation:
        """Return the first recorded observation that matches, waiting up to `timeout`."""
        deadline = time.monotonic() + timeout
        with self._lock:
            checked = 0
            while True:
                for item in self.observations[checked:]:
                    if predicate(item):
                        return item
                checked = len(self.observations)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("no matching Sparkplug message arrived")
                self._lock.wait(remaining)

    def _receive(self, message: Message) -> None:
        if self.host_id is not None and not self._stopping and self._offline_about_me(message):
            # Someone said we are offline: a Primary Host must answer with its online STATE.
            self._connection.publish(
                message.topic, state_payload(True, self.connect_ms), qos=1, retain=True, wait=False
            )
        with self._lock:
            observation = self.tracker.observe(message)
            self.observations.append(observation)
            self._lock.notify_all()
        if self._sink is not None:
            self._sink.write(json.dumps(observation.to_json(), separators=(",", ":")) + "\n")
            self._sink.flush()
        if self.request_rebirth and observation.request_rebirth is not None:
            group, node = observation.request_rebirth
            topic = str(Topic(MessageType.NCMD, group=group, node=node))
            self._connection.publish(
                topic, rebirth_command(time.time_ns() // 1_000_000), wait=False
            )
        if self._callback is not None:
            self._callback(observation)
