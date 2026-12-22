"""Reference Sparkplug B 3.0 Edge Node simulator driven by a scenario."""

from __future__ import annotations

import functools
import json
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from spbcheck.codec import CodecError, DataType, Metric, Payload, Value, decode, encode
from spbcheck.mqtt import Broker, BrokerError, Connection, Will, reconnect
from spbcheck.scenario import (
    DataStep,
    MetricSpec,
    RawStep,
    Scenario,
    SessionStep,
    SleepStep,
    typed_value,
)
from spbcheck.session import BDSEQ, REBIRTH, Message
from spbcheck.topic import MessageType, Topic, TopicError


def _ignore(_text: str) -> None:
    pass


def _current(old: Value, update: Value) -> Value:
    """DATA may omit unchanged members at any level; the next birth must contain them."""
    if not (
        isinstance(update, dict)
        and isinstance(old, dict)
        and update.get("template_ref")
        and update.get("template_ref") == old.get("template_ref")
    ):
        return update
    current = {**old, **update}
    for key in ("metrics", "parameters"):
        fields = {item["name"]: item for item in old.get(key, [])}
        for item in update.get(key, []):
            name = item["name"]
            if item.get("datatype") == "TEMPLATE" and "value" in item and name in fields:
                item = {**item, "value": _current(fields[name].get("value"), item["value"])}
            fields[name] = item
        if fields:
            current[key] = list(fields.values())
    return current


def now_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass(frozen=True)
class Write:
    """One write the node answers, as a responder sees it."""

    device: str | None
    #: The written metric's name.
    name: str
    #: The value the node now reports for it.
    value: Value
    #: Why the node refused the write, or "" when it applied it.
    refusal: str
    #: The answer's time, in ms.
    time: int
    #: The metrics the node or device declares, with their datatypes.
    declared: Mapping[str, DataType]


#: Adds metrics to the answer to a write, such as a product's response metric. A refused
#: write is answered only when its responder adds a metric.
Responder = Callable[[Write], dict[str, Value]]


class NodeSimulator:
    """Publishes a scenario as an Edge Node, following Sparkplug 3.0 session rules.

    * bdSeq starts at 0 and increments (mod 256) for each CONNECT; Will and NBIRTH share it.
    * seq is 0 in NBIRTH and increments mod 256 over every sequenced message.
    * Aliases are allocated from 1 in declaration order when `use_aliases` is set.
    * An NCMD `Node Control/Rebirth` = true triggers NBIRTH and all DBIRTHs.
    * Received commands are recorded in `commands`.
    * A write to a `writable` metric, of its birth datatype and with a value, to a node or
      device born in this session, is applied and answered with NDATA/DDATA carrying the
      new value and this node's time. Other writes are logged and ignored.
    * The answer echoes the command metric's properties (a request id, say). A `respond`
      function adds metrics to it, and may answer a refused write.
    * A metric's `answer` breaks this on purpose: `none` ignores the write, `duplicate`
      answers twice, `wrong-value` keeps the old value and reports it, `wrong-id` changes
      each echoed String property; `answer_delay` sends the answer late.
    * With `primary_host_id` it waits for a valid online STATE (right id, online true,
      timestamp not older than the last STATE) before its births. A later valid offline
      STATE makes it publish NDEATH, disconnect and reconnect, waiting again.
    * With `births: false` it connects without births; fault steps then break these
      rules on purpose (see `spbcheck.scenario`).
    * A lost connection (the broker went away) is reopened every second with the next
      bdSeq, followed by births; messages due while offline are dropped and logged.
    """

    def __init__(
        self,
        broker: Broker,
        scenario: Scenario,
        clock: Callable[[], int] = now_ms,
        log: Callable[[str], None] | None = None,
        connection: Callable[[Broker, str], Connection] = Connection,
        sleep: Callable[[float], None] = time.sleep,
        respond: Responder | None = None,
    ) -> None:
        self.broker = broker
        self.respond = respond
        self.scenario = scenario
        self.clock = clock
        self.log: Callable[[str], None] = log or _ignore
        self._new_connection = connection
        self._sleep = sleep
        self.bdseq = 0
        self.seq = 0
        self.commands: list[tuple[Topic, Payload]] = []
        self.values: dict[tuple[str | None, str], Value] = {}
        self.aliases: dict[tuple[str | None, str], int] = {}
        self.specs: dict[tuple[str | None, str], MetricSpec] = {}
        self.born_devices: set[str] = set()  # devices with a DBIRTH since the last NBIRTH
        self._lock = threading.RLock()
        self._connection: Connection | None = None
        self._host_timestamp: int | None = None
        self._host_online = threading.Event()
        self._walking = False
        self._stopped = False
        #: An NBIRTH went out on the current connection: until then a node with births
        #: sends no DBIRTH, DDEATH or DATA (it may be waiting for its Primary Host).
        self._born = False
        #: Set by a user disconnect(); a pending Primary Host reconnect must not undo it.
        self._closed = False
        #: Bumped by disconnect(): a reconnect loop of an older session stops.
        self._generation = 0
        #: Publishing waits for completion, which the network thread must not do; one
        #: worker answers writes in the order they arrived.
        self._writer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="spbcheck-writes")
        self._client_id = f"spbcheck-node-{scenario.node}-{uuid.uuid4().hex[:6]}"
        alias = 1
        for device, metrics in [(None, scenario.node_metrics)] + [
            (d.id, d.metrics) for d in scenario.devices
        ]:
            for spec in metrics:
                key = (device, spec.name)
                self.specs[key] = spec
                self.values[key] = spec.initial
                if scenario.use_aliases:
                    self.aliases[key] = spec.alias if spec.alias is not None else alias
                    alias = max(alias, self.aliases[key]) + 1

    # -- topics and payloads --------------------------------------------

    def _topic(self, message_type: MessageType, device: str | None = None) -> str:
        return str(
            Topic(message_type, group=self.scenario.group, node=self.scenario.node, device=device)
        )

    def _next_seq(self) -> int:
        value = self.seq
        self.seq = (self.seq + 1) % 256
        return value

    def _metric(self, device: str | None, name: str, birth: bool, timestamp: int | None) -> Metric:
        key = (device, name)
        spec = self.specs[key]
        value = self.values[key]
        alias = self.aliases.get(key)
        return Metric(
            name=name if birth or alias is None else None,
            alias=alias,
            datatype=spec.datatype,
            properties=spec.properties if birth else {},
            metadata=spec.metadata,
            value=value,
            is_null=value is None,
            timestamp=timestamp,
        )

    def _publish(
        self, topic: str, payload: Payload, retain: bool = False, datatypes: bool = False
    ) -> None:
        """QoS 0. DATA leaves datatypes out unless `datatypes` keeps them. Offline, the
        message is dropped: the births after the reconnect carry the current values."""
        connection = self._connection
        if connection is None or not connection.connected:
            self.log(f"dropped {topic} seq={payload.seq} (offline)")
            return
        kind = Topic.parse(topic).message_type
        if kind is not MessageType.NBIRTH and self.scenario.births and not self._born:
            self.log(f"dropped {topic} seq={payload.seq} (not born yet)")
            return
        strip = kind in (MessageType.NDATA, MessageType.DDATA) and not datatypes
        try:
            connection.publish(topic, encode(payload, strip_datatypes=strip), retain=retain)
        except BrokerError:
            if connection.connected:
                raise
            self.log(f"dropped {topic} seq={payload.seq} (connection lost)")
            return
        self.log(f"sent {topic} seq={payload.seq}")

    def _ndeath(self, bdseq: int | None = None) -> Payload:
        return Payload(
            timestamp=self.clock(),
            metrics=[
                Metric(
                    name=BDSEQ,
                    datatype=DataType.INT64,
                    value=self.bdseq if bdseq is None else bdseq,
                )
            ],
        )

    # -- session --------------------------------------------------------

    def connect(self) -> None:
        self._closed = False
        self._connect()

    def _connect(self, host_timeout: float | None = 30.0, generation: int | None = None) -> None:
        """Open a session. `host_timeout=None` waits for the Primary Host as long as it takes,
        as an Edge Node that lost its session must. A reconnect loop passes its `generation`,
        so it never opens a session after a later disconnect()."""
        self._stopped = False
        self._born = False
        with self._lock:
            if self._closed or generation not in (None, self._generation):
                return
            connection = self._new_connection(self.broker, self._client_id)
            connection.on_message(self._receive)
            connection.on_lost(lambda: self._lost(connection))
            will = Will(self._topic(MessageType.NDEATH), encode(self._ndeath()), qos=1)
            connection.connect(will)
            self._connection = connection
            connection.subscribe(
                self._topic(MessageType.NCMD),
                self._topic(MessageType.DCMD, "x").rsplit("/", 1)[0] + "/+",
                qos=1,
            )
        if self.scenario.primary_host_id:
            # Wait outside the lock so disconnect() can interrupt the wait.
            self._wait_for_host(connection, host_timeout)
        with self._lock:
            if self._stopped or self._connection is not connection:
                return
            if self.scenario.births:
                self.birth()

    def _lost(self, connection: Connection) -> None:
        with self._lock:
            if self._closed or connection is not self._connection:
                return
            self._connection = None
            # That connection's Will carried this bdSeq; the next CONNECT takes the next.
            self.bdseq = (self.bdseq + 1) % 256
        self.log("connection lost; reconnecting")
        self._reconnect()

    def _reconnect(self) -> None:
        generation = self._generation
        reconnect(
            lambda: self._reopen(generation),
            lambda: self._closed or self._generation != generation,
            self.log,
        )

    def _reopen(self, generation: int) -> None:
        try:
            self._connect(host_timeout=None, generation=generation)
        except Exception:
            with self._lock:
                if self._connection is not None:
                    self._disconnect()  # a half-open session ends cleanly, with its bdSeq
            raise

    def _wait_for_host(self, connection: Connection, timeout: float | None = 30.0) -> None:
        self._host_online.clear()
        connection.subscribe(
            str(Topic(MessageType.STATE, host_id=self.scenario.primary_host_id)), qos=1
        )
        if not self._host_online.wait(timeout) and not self._stopped:
            raise TimeoutError(f"primary host {self.scenario.primary_host_id} is not online")

    def _host_state(self, message: Message) -> None:
        """Sparkplug 3.0 Primary Host rules for a STATE on the configured host id."""
        try:
            fields = json.loads(message.payload)
        except ValueError:
            return
        if not isinstance(fields, dict):
            return
        state: dict[str, object] = fields  # pyright: ignore[reportUnknownVariableType]
        online, stamp = state.get("online"), state.get("timestamp")
        if not isinstance(online, bool) or not isinstance(stamp, int):
            return
        if self._host_timestamp is not None and stamp < self._host_timestamp:
            self.log(f"ignored stale STATE {state}")
            return
        self._host_timestamp = stamp
        if online:
            self._host_online.set()
            return
        was_online = self._host_online.is_set()
        self._host_online.clear()
        if was_online and not self._walking:
            self._walking = True
            # Do not block the network thread: end this session and start over.
            threading.Thread(target=self._walk, daemon=True).start()

    def _walk(self) -> None:
        try:
            with self._lock:
                if self._closed or self._connection is None:
                    return
                self._disconnect()
            self._reconnect()
        finally:
            self._walking = False

    def birth(self) -> None:
        with self._lock:
            self.nbirth()
            for device in self.scenario.devices:
                self.dbirth(device.id)

    def nbirth(self, bdseq: int | None = None) -> None:
        """NBIRTH alone. `bdseq` overrides the session's (and the Will's) bdSeq."""
        with self._lock:
            self.seq = 0
            self.born_devices.clear()
            timestamp = self.clock()
            metrics = [
                Metric(
                    name=BDSEQ,
                    datatype=DataType.INT64,
                    value=self.bdseq if bdseq is None else bdseq,
                    timestamp=timestamp,
                ),
                Metric(name=REBIRTH, datatype=DataType.BOOLEAN, value=False, timestamp=timestamp),
            ]
            metrics += [
                self._metric(None, s.name, True, timestamp) for s in self.scenario.node_metrics
            ]
            self._publish(
                self._topic(MessageType.NBIRTH),
                Payload(timestamp=timestamp, seq=self._next_seq(), metrics=metrics),
            )
            self._born = True

    def ndeath(self, bdseq: int | None = None) -> None:
        """NDEATH on the open connection, which stays open (a stale or premature death)."""
        with self._lock:
            if self._connection is None:
                self.log("dropped NDEATH (offline)")
                return
            topic = self._topic(MessageType.NDEATH)
            self._connection.publish(topic, encode(self._ndeath(bdseq)), qos=1)
            self.log(f"sent {topic}")

    def dbirth(self, device: str) -> None:
        with self._lock:
            spec = next(d for d in self.scenario.devices if d.id == device)
            timestamp = self.clock()
            metrics = [self._metric(device, s.name, True, timestamp) for s in spec.metrics]
            self.born_devices.add(device)
            self._publish(
                self._topic(MessageType.DBIRTH, device),
                Payload(timestamp=timestamp, seq=self._next_seq(), metrics=metrics),
            )

    def ddeath(self, device: str) -> None:
        with self._lock:
            self.born_devices.discard(device)
            self._publish(
                self._topic(MessageType.DDEATH, device),
                Payload(timestamp=self.clock(), seq=self._next_seq()),
            )

    def data(
        self,
        values: dict[str, Value],
        device: str | None = None,
        *,
        retain: bool = False,
        timestamps: bool = True,
        metric_timestamps: bool = True,
        historical: bool = False,
        datatypes: dict[str, DataType] | None = None,
        aliases: dict[str, int] | None = None,
        properties: dict[str, dict[str, object]] | None = None,
        remember: bool = True,
    ) -> None:
        """NDATA or DDATA. The keyword options inject faults (see `DataStep`).

        A changed datatype or alias keeps the datatypes on the wire, so a Host can still
        decode the metric and report the actual fault instead of an undecodable payload.
        """
        datatypes = datatypes or {}
        aliases = aliases or {}
        properties = properties or {}
        with self._lock:
            timestamp = self.clock() if timestamps else None
            for name, value in values.items():
                if remember and not historical and name not in datatypes:
                    self.values[(device, name)] = _current(self.values[(device, name)], value)
            metrics: list[Metric] = []
            for name, value in values.items():
                metric = self._metric(device, name, False, timestamp if metric_timestamps else None)
                metric.is_historical = historical
                metric.value = value
                metric.is_null = value is None
                metric.properties = properties.get(name, {})
                if name in datatypes:
                    metric.datatype = datatypes[name]
                if name in aliases:
                    metric.name, metric.alias = None, aliases[name]
                metrics.append(metric)
            kind = MessageType.NDATA if device is None else MessageType.DDATA
            self._publish(
                self._topic(kind, device),
                Payload(timestamp=timestamp, seq=self._next_seq(), metrics=metrics),
                retain=retain,
                datatypes=bool(datatypes or aliases),
            )

    def raw(
        self,
        message_type: MessageType,
        payload: bytes,
        device: str | None = None,
        qos: int = 0,
        retain: bool = False,
    ) -> None:
        """Publish bytes unchanged on this node's topic; seq is not touched."""
        with self._lock:
            if self._connection is None:
                self.log(f"dropped raw {message_type} (offline)")
                return
            topic = self._topic(message_type, device)
            self._connection.publish(topic, payload, qos=qos, retain=retain)
            self.log(f"sent raw {topic} ({len(payload)} bytes)")

    def disconnect(self, crash: bool = False) -> None:
        """Clean disconnect publishes NDEATH first; `crash=True` relies on the Will."""
        self._closed = True
        self._generation += 1
        self._disconnect(crash)

    def _disconnect(self, crash: bool = False) -> None:
        self._stopped = True
        self._host_online.set()  # release a reconnect that is waiting for the host
        with self._lock:
            if self._connection is None:
                return
            if not crash and self._connection.connected:
                try:
                    self._connection.publish(
                        self._topic(MessageType.NDEATH), encode(self._ndeath()), qos=1
                    )
                except BrokerError as error:  # the connection went while it was ending
                    self.log(f"NDEATH not sent: {error}")
            self._connection.close(force=crash)
            self._connection = None
            self.bdseq = (self.bdseq + 1) % 256

    def run(self) -> None:
        """Connect and play the scenario steps once."""
        self.connect()
        for step in self.scenario.steps:
            if isinstance(step, SleepStep):
                self._sleep(step.seconds)
            elif isinstance(step, DataStep):
                self.data(
                    {
                        k: typed_value(
                            k, step.datatypes.get(k, self.specs[(step.device, k)].datatype), v
                        )
                        for k, v in step.values.items()
                    },
                    step.device,
                    retain=step.retain,
                    timestamps=step.timestamps,
                    metric_timestamps=step.metric_timestamps,
                    historical=step.historical,
                    datatypes=step.datatypes,
                    aliases=step.aliases,
                )
            elif isinstance(step, SessionStep):
                if step.action == "nbirth":
                    self.nbirth(step.bdseq)
                else:
                    self.ndeath(step.bdseq)
            elif isinstance(step, RawStep):
                self.raw(step.type, step.payload, step.device, step.qos, step.retain)
            elif step.action == "rebirth":
                self.birth()
            elif step.action == "reconnect":
                self.disconnect(crash=True)
                self.connect()
            elif step.action == "die":
                self.disconnect(crash=True)
            elif step.action == "connect":
                self.connect()
            elif step.action == "seq_skip":
                with self._lock:
                    self._next_seq()
            elif step.action == "ddeath":
                assert step.device is not None
                self.ddeath(step.device)
            else:
                assert step.device is not None
                self.dbirth(step.device)

    # -- commands -------------------------------------------------------

    def _receive(self, message: Message) -> None:
        if self.scenario.primary_host_id and message.topic == str(
            Topic(MessageType.STATE, host_id=self.scenario.primary_host_id)
        ):
            self._host_state(message)
            return
        try:
            topic = Topic.parse(message.topic)
        except TopicError:
            return
        if topic.message_type not in (MessageType.NCMD, MessageType.DCMD):
            return
        types: dict[int | str, DataType] = {REBIRTH: DataType.BOOLEAN}
        for key, spec in self.specs.items():
            if key[0] == topic.device:
                types[spec.name] = spec.datatype
                if key in self.aliases:
                    types[self.aliases[key]] = spec.datatype
        try:
            payload = decode(message.payload, types)
        except CodecError as error:
            self.log(f"ignored malformed {message.topic}: {error}")
            return
        self.commands.append((topic, payload))
        self.log(f"received {message.topic}")
        if topic.message_type is MessageType.NCMD and any(
            m.name == REBIRTH and m.value is True for m in payload.metrics
        ):
            # Rebirth from the network thread must not block on publish completion.
            threading.Thread(target=self._rebirth_if_connected, daemon=True).start()
        self._writer.submit(self._apply, topic.device, payload)

    def _writes(self, device: str | None, payload: Payload) -> list[tuple[Metric, MetricSpec, str]]:
        """Each command metric this node knows, with why it refuses the write ("" when it
        takes it). An Edge Node must not act on a write it can't apply as asked: a refusal
        is logged and changes nothing."""
        if not self._born or (device is not None and device not in self.born_devices):
            if any(m.name != REBIRTH for m in payload.metrics):
                self.log(f"ignored the writes to {device or 'the node'}: not born")
            return []
        names = {alias: key[1] for key, alias in self.aliases.items() if key[0] == device}
        decided: list[tuple[Metric, MetricSpec, str]] = []
        for metric in payload.metrics:
            if metric.name == REBIRTH:
                continue
            name = metric.name
            if name is None and metric.alias is not None:
                name = names.get(metric.alias)
            spec = self.specs.get((device, name)) if name is not None else None
            if spec is None:
                self.log(f"ignored a write to {name or f'alias {metric.alias}'}: no such metric")
                continue
            refusal = ""
            if not spec.writable:
                refusal = f"{spec.name} is not writable"
            elif metric.datatype != spec.datatype:
                wrong = metric.datatype.name if metric.datatype is not None else "none"
                refusal = f"{spec.name} takes {spec.datatype.name}, not {wrong}"
            elif metric.is_null or metric.value is None:
                refusal = f"{spec.name} needs a value"
            if refusal:
                self.log(f"ignored a write: {refusal}")
            decided.append((metric, spec, refusal))
        return decided

    def _apply(self, device: str | None, payload: Payload) -> None:
        # Under the lock, so no birth or death step runs between the check and the answer.
        with self._lock:
            for metric, spec, refusal in self._writes(device, payload):
                if spec.answer == "none":
                    continue
                result: dict[str, Value] = {}
                properties: dict[str, dict[str, object]] = {}
                reported = metric.value
                if not refusal:
                    if spec.answer == "wrong-value":
                        reported = self.values[(device, spec.name)]  # it keeps its old value
                    else:
                        self.values[(device, spec.name)] = metric.value
                        self.log(f"applied {spec.name}={metric.value!r}")
                    result[spec.name] = reported
                    echo = self._echo(spec, metric)
                    if echo:
                        properties[spec.name] = echo
                added = self._responder_metrics(device, spec.name, reported, refusal)
                if refusal and not added:
                    continue  # nothing to answer a refusal with
                result.update(added)
                send = functools.partial(
                    self._answer,
                    device,
                    list(added),
                    result,
                    properties,
                    self._connection,
                    spec.answer == "duplicate",
                )
                if spec.answer_delay:
                    timer = threading.Timer(spec.answer_delay, send)
                    timer.daemon = True
                    timer.start()
                else:
                    send()

    def _echo(self, spec: MetricSpec, metric: Metric) -> dict[str, object]:
        """The command metric's properties, for the answer; `wrong-id` changes the String ones.
        A property that can't be encoded (sent without a type) is logged and left out."""
        echo: dict[str, object] = {}
        changed = False
        for key, value in metric.properties.items():
            if spec.answer == "wrong-id" and isinstance(value, str):
                value, changed = f"{value}-wrong", True
            # Checked before sending: an answer that fails to encode would skip a seq.
            try:
                encode(Payload(metrics=[Metric(key, properties={key: value})]))
            except CodecError as error:
                self.log(f"not echoed: property {key} of {spec.name}: {error}")
                continue
            echo[key] = value
        if spec.answer == "wrong-id" and not changed:
            self.log(f"wrong-id: {spec.name}'s command has no String property to change")
        return echo

    def _responder_metrics(
        self, device: str | None, name: str, value: Value, refusal: str
    ) -> dict[str, Value]:
        """What the responder adds to an answer: only metrics the node or device declares."""
        if self.respond is None:
            return {}
        declared = {n: m.datatype for (d, n), m in self.specs.items() if d == device}
        try:
            added = self.respond(Write(device, name, value, refusal, self.clock(), declared))
        except Exception as error:
            self.log(f"the responder failed on a write to {name}: {error!r}")
            return {}
        for key, value in list(added.items()):
            # Checked before sending: an answer that fails to encode would skip a seq.
            try:
                if key not in declared:
                    raise CodecError("it is not declared")
                encode(Payload(metrics=[Metric(key, datatype=declared[key], value=value)]))
            except CodecError as error:
                self.log(f"the responder's {key}={value!r} is left out: {error}")
                del added[key]
        return added

    def _answer(
        self,
        device: str | None,
        added: list[str],
        result: dict[str, Value],
        properties: dict[str, dict[str, object]],
        connection: Connection | None,
        duplicate: bool,
    ) -> None:
        """Publishes one answer, unless the session it belongs to has ended: every session
        (also one reopened after a lost connection) has its own connection."""
        with self._lock:
            if (
                connection is None
                or self._connection is not connection
                or not self._born
                or (device is not None and device not in self.born_devices)
            ):
                return
            try:
                for _ in range(2 if duplicate else 1):
                    self.data(result, device, properties=properties, remember=False)
            except (BrokerError, CodecError) as error:
                self.log(f"the answer to a write was not sent: {error}")
                return
            for name in added:
                self.values[(device, name)] = result[name]  # births carry the last answer

    def _rebirth_if_connected(self) -> None:
        with self._lock:
            if self._connection is not None:
                self.birth()
