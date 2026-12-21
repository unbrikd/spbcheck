"""Behaviour probes: send a stimulus to an Edge Node or Host and judge its reaction.

Passive observation cannot show what a client does *in response* to something, for
example a Primary Host going offline. Each probe here drives the client under test
through a real broker and returns `ProbeResult`s whose codes come from
`spbcheck.codes`, like every other spbcheck check.

Edge Node probes play the configured Primary Host:
- `probe_primary_host_wait`: no birth before an online STATE, and only for the right
  host id, an online flag and a current timestamp.
- `probe_primary_host_offline`: a valid offline STATE makes the node publish NDEATH,
  disconnect and come back once the host is online, without reusing its bdSeq; a
  stale offline STATE does not.
- `probe_rebirth`: a rebirth request is answered with NBIRTH and every DBIRTH.

Host probes play an Edge Node:
- `probe_host_state_republish`: an offline STATE on the Host's own id makes it
  republish online STATE with its Will timestamp.
- `probe_host_seq_gap`: an out-of-order seq that is not filled leads to a rebirth
  request, and one that is filled within the reorder timeout does not.
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from spbcheck.codec import DataType, Metric, Payload, decode, encode
from spbcheck.codes import CODES
from spbcheck.host import Host, rebirth_command, state_payload
from spbcheck.mqtt import Broker, Connection, Will
from spbcheck.session import BDSEQ, REBIRTH, Message, Observation
from spbcheck.topic import MessageType, Topic


@dataclass
class ProbeResult:
    probe: str
    violations: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    notes: list[str] = field(default_factory=list[str])

    def fail(self, code: str, detail: str) -> None:
        if code not in CODES:
            raise KeyError(code)
        self.violations.append((code, detail))

    @property
    def codes(self) -> list[str]:
        return [code for code, _ in self.violations]

    @property
    def ok(self) -> bool:
        return not self.violations


def _kind(message_type: MessageType, device: str | None = None) -> Callable[[Observation], bool]:
    def match(item: Observation) -> bool:
        return (
            item.topic is not None
            and item.topic.message_type is message_type
            and (device is None or item.topic.device == device)
        )

    return match


def _now() -> int:
    return time.time_ns() // 1_000_000


def _seen(sniffer: Host, predicate: Callable[[Observation], bool], timeout: float) -> bool:
    try:
        sniffer.wait_for(predicate, timeout=timeout)
    except TimeoutError:
        return False
    return True


class _FakeHost:
    """Publishes retained STATE for a host id, as a Primary Host would."""

    def __init__(self, broker: Broker, host_id: str) -> None:
        self.topic = str(Topic(MessageType.STATE, host_id=host_id))
        self.connection = Connection(broker)
        self.connection.connect()

    def state(self, online: bool, timestamp: int) -> None:
        self.connection.publish(self.topic, state_payload(online, timestamp), qos=1, retain=True)

    def close(self) -> None:
        self.connection.publish(self.topic, b"", qos=1, retain=True)  # clear the retained STATE
        self.connection.close()


# -- Edge Node probes ----------------------------------------------------------------


def check_broker_walk(
    taps: Sequence[Sequence[dict[str, Any]]], group: str, node: str, host_id: str
) -> ProbeResult:
    """Check a controlled walk through the ordered taps and back to the first broker.

    Capture on one machine from before the first CONNECT through the final NBIRTH.
    Drive each move with offline STATE; all brokers must be reachable throughout.
    """
    result = ProbeResult("broker-walk")
    if len(taps) < 2:
        raise ValueError("a walk requires at least two taps")
    death = str(Topic(MessageType.NDEATH, group, node))
    birth = str(Topic(MessageType.NBIRTH, group, node))
    state = str(Topic(MessageType.STATE, host_id=host_id))
    events = [
        (i, r)
        for i, records in enumerate(taps)
        for r in records
        if r["record"] in ("packet", "close")
    ]
    active: tuple[int, int] | None = None
    last: dict[int, int] = {}
    previous = None
    visits: list[int] = []
    online = offline = born = died = False
    for i, r in sorted(events, key=lambda event: event[1]["monotonic_ns"]):
        key = (i, r["connection"])
        packet = r.get("type")
        if packet == "CONNECT" and r.get("will") and r["will"]["topic"] == death:
            if active is not None:
                result.fail("descriptor-duplicate", f"CONNECT on {i} while {active} is still open")
            seq = r["will"].get("bdseq")
            if seq is None or (previous is not None and seq != (previous + 1) % 256):
                result.fail("bdseq-not-incremented", f"Will bdSeq {seq} after {previous}")
            previous = seq
            active = key
            online = offline = born = died = False
            visits.append(i)
        elif key != active:
            continue
        elif packet == "DISCONNECT" or r["record"] == "close":
            if not (born and offline and died and packet == "DISCONNECT" and r["from"] == "client"):
                result.fail("primary-host-offline-ignored", f"incomplete departure from {i}")
            active = None
        elif packet == "PUBLISH" and r["from"] == "broker" and r["topic"] == state:
            if "online" in r and r["timestamp"] >= last.get(i, 0):
                last[i] = r["timestamp"]
                online = r["online"]
                offline = not online
        elif packet == "PUBLISH" and r["from"] == "client":
            if r["topic"] == birth:
                if not online:
                    result.fail("primary-host-wait", f"NBIRTH before online STATE on {i}")
                born = True
            elif r["topic"] == death:
                died = offline
    if visits != [*range(len(taps)), 0] or not born or not online or active is None:
        result.fail(
            "primary-host-offline-ignored", f"expected a complete walk and return, saw {visits}"
        )
    return result


def probe_primary_host_wait(
    broker: Broker,
    group: str,
    host_id: str,
    start_node: Callable[[], None],
    settle: float = 3.0,
) -> ProbeResult:
    """`start_node` starts the Edge Node configured with `host_id` as Primary Host. It should
    return once the node has connected: `settle` times the node, not its start-up."""
    result = ProbeResult("primary-host-wait")
    sniffer = Host(broker, groups=(group,))
    sniffer.start()
    fake = _FakeHost(broker, host_id)
    other = _FakeHost(broker, f"{host_id}-other")
    try:
        now = _now()
        fake.state(True, now - 10_000)  # an older online STATE: the latest valid one
        fake.state(False, now)  # ... then the host went offline
        other.state(True, now)  # a different host is online
        start_node()
        stages = [
            ("no STATE online yet", None),
            ("online STATE of another host id", "wrong-id"),
            ("online STATE with an older timestamp", "stale"),
        ]
        for label, stage in stages:
            if stage == "stale":
                fake.state(True, now - 5_000)
            if _seen(sniffer, _kind(MessageType.NBIRTH), settle):
                result.fail("primary-host-wait", f"NBIRTH with {label}")
                return result
        fake.state(True, _now())
        if not _seen(sniffer, _kind(MessageType.NBIRTH), max(settle, 10.0)):
            result.fail("primary-host-wait", "no NBIRTH after a valid online STATE")
        else:
            result.notes.append("NBIRTH only after a valid online STATE")
    finally:
        other.close()
        fake.close()
        sniffer.stop()
    return result


def probe_primary_host_offline(
    broker: Broker,
    group: str,
    node: str,
    host_id: str,
    start_node: Callable[[], None],
    timeout: float = 15.0,
) -> ProbeResult:
    """`start_node` starts the Edge Node and should return once it has connected, so
    `timeout` times the node, not its start-up. The probe acts as its Primary Host throughout."""
    result = ProbeResult("primary-host-offline")
    sniffer = Host(broker, groups=(group,))
    sniffer.start()
    fake = _FakeHost(broker, host_id)
    try:
        online_at = _now()
        fake.state(True, online_at)
        start_node()
        if not _seen(sniffer, _kind(MessageType.NBIRTH), timeout):
            result.fail("primary-host-wait", "no NBIRTH while the Primary Host is online")
            return result
        # A stale offline STATE (older than the online one) must be ignored.
        fake.state(False, online_at - 1_000)
        if _seen(sniffer, _kind(MessageType.NDEATH), 3.0):
            result.fail("primary-host-stale-offline", "NDEATH after an older offline STATE")
            return result
        mark = len(sniffer.observations)
        fake.state(False, _now())
        if not _seen(
            sniffer,
            lambda item: (
                sniffer.observations.index(item) >= mark and _kind(MessageType.NDEATH)(item)
            ),
            timeout,
        ):
            result.fail("primary-host-offline-ignored", "no NDEATH after a valid offline STATE")
            return result
        mark = len(sniffer.observations)
        if _seen(
            sniffer,
            lambda item: (
                sniffer.observations.index(item) >= mark and _kind(MessageType.NBIRTH)(item)
            ),
            3.0,
        ):
            result.fail("primary-host-wait", "NBIRTH while the Primary Host is offline")
            return result
        fake.state(True, _now())
        if not _seen(
            sniffer,
            lambda item: (
                sniffer.observations.index(item) >= mark and _kind(MessageType.NBIRTH)(item)
            ),
            timeout,
        ):
            result.fail("primary-host-offline-ignored", "no new session once the host is online")
        else:
            result.notes.append("NDEATH on offline STATE and a new session when it returned")
        # The new session must not reuse the dead session's bdSeq. A higher one than the
        # next is allowed: a CONNECT that never reached NBIRTH also takes a bdSeq.
        for item in sniffer.observations:
            for violation in item.violations:
                if violation.code == "bdseq-reused":
                    result.fail(violation.code, violation.detail)
        tracker = sniffer.tracker.node(group, node)
        result.notes.append(f"births seen: {tracker.births}")
    finally:
        fake.close()
        sniffer.stop()
    return result


def probe_rebirth(
    broker: Broker,
    group: str,
    node: str,
    devices: tuple[str, ...],
    timeout: float = 15.0,
) -> ProbeResult:
    """The Edge Node must already be online. Sends a rebirth request and checks the reply."""
    result = ProbeResult("rebirth")
    sniffer = Host(broker, groups=(group,))
    sniffer.start()
    try:
        mark = len(sniffer.observations)
        sniffer.send(str(Topic(MessageType.NCMD, group=group, node=node)), rebirth_command(_now()))
        if not _seen(
            sniffer,
            lambda item: (
                sniffer.observations.index(item) >= mark and _kind(MessageType.NBIRTH)(item)
            ),
            timeout,
        ):
            result.fail("rebirth-ignored", "no NBIRTH after a rebirth request")
            return result
        for device in devices:
            if not _seen(sniffer, _kind(MessageType.DBIRTH, device), timeout):
                result.fail("rebirth-incomplete", f"no DBIRTH for {device} after the NBIRTH")
        birth = next(
            i
            for i, item in enumerate(sniffer.observations)
            if i >= mark and _kind(MessageType.NBIRTH)(item)
        )
        # The sniffer joined mid-session, so only messages from the new NBIRTH on count.
        for item in sniffer.observations[birth:]:
            for v in item.violations:
                if v.severity.value == "error":
                    result.fail(v.code, f"{item.message.topic}: {v.detail}")
    finally:
        sniffer.stop()
    return result


# -- Host probes ---------------------------------------------------------------------


def probe_host_state_republish(broker: Broker, host_id: str, timeout: float = 10.0) -> ProbeResult:
    """The Host must be online. Publishes an offline STATE on its id and checks the reply."""
    result = ProbeResult("host-state-republish")
    topic = str(Topic(MessageType.STATE, host_id=host_id))
    states: list[dict[str, object]] = []
    watcher = Connection(broker, mqtt5=True)

    def collect(message: Message) -> None:
        if message.topic == topic and message.payload:
            states.append(json.loads(message.payload) | {"_retain": message.retain})

    watcher.on_message(collect)
    watcher.connect()
    watcher.subscribe(topic, qos=1)
    try:
        deadline = time.monotonic() + timeout
        while not any(s.get("online") is True for s in states):
            if time.monotonic() > deadline:
                result.fail("host-birth-missing", f"{host_id} has no online STATE")
                return result
            time.sleep(0.05)
        original = next(s for s in states if s.get("online") is True)["timestamp"]
        assert isinstance(original, int)
        mark = len(states)
        watcher.publish(topic, state_payload(False, original), qos=1, retain=True)
        deadline = time.monotonic() + timeout
        while True:
            later = [s for s in states[mark:] if s.get("online") is True]
            if later:
                break
            if time.monotonic() > deadline:
                result.fail("host-state-not-republished", "no online STATE after an offline one")
                return result
            time.sleep(0.05)
        if later[0]["timestamp"] != original:
            result.fail(
                "state-will-timestamp-mismatch",
                f"republished timestamp {later[0]['timestamp']} != {original}",
            )
        if not later[0]["_retain"]:
            result.fail("state-not-retained", "republished STATE is not retained")
        result.notes.append("online STATE republished with the Will timestamp")
    finally:
        watcher.close()
    return result


class _ScriptedNode:
    """A minimal Edge Node for Host probes that sends exactly the seq numbers given."""

    def __init__(self, broker: Broker, group: str, node: str) -> None:
        self.group, self.node = group, node
        self.connection = Connection(broker)
        self.commands: list[tuple[int, Payload]] = []
        self.connection.on_message(self._command)
        death = encode(
            Payload(timestamp=_now(), metrics=[Metric(BDSEQ, datatype=DataType.INT64, value=0)])
        )
        self.connection.connect(Will(self._topic(MessageType.NDEATH), death, qos=1))
        self.connection.subscribe(self._topic(MessageType.NCMD), qos=1)

    def _topic(self, kind: MessageType) -> str:
        return str(Topic(kind, group=self.group, node=self.node))

    def _command(self, message: Message) -> None:
        payload = decode(message.payload, {REBIRTH: DataType.BOOLEAN})
        self.commands.append((time.monotonic_ns(), payload))

    def rebirths(self) -> list[int]:
        return [
            at
            for at, payload in self.commands
            if any(m.name == REBIRTH and m.value is True for m in payload.metrics)
        ]

    def birth(self) -> None:
        stamp = _now()
        metrics = [
            Metric(BDSEQ, datatype=DataType.INT64, value=0, timestamp=stamp),
            Metric(REBIRTH, datatype=DataType.BOOLEAN, value=False, timestamp=stamp),
            Metric("Value", alias=1, datatype=DataType.INT32, value=0, timestamp=stamp),
        ]
        self._send(MessageType.NBIRTH, 0, metrics)

    def data(self, seq: int) -> None:
        stamp = _now()
        self._send(
            MessageType.NDATA,
            seq,
            [Metric(alias=1, datatype=DataType.INT32, value=seq, timestamp=stamp)],
            strip=True,
        )

    def _send(
        self, kind: MessageType, seq: int, metrics: list[Metric], strip: bool = False
    ) -> None:
        payload = Payload(timestamp=_now(), seq=seq, metrics=metrics)
        self.connection.publish(self._topic(kind), encode(payload, strip_datatypes=strip))

    def close(self) -> None:
        self.connection.close(force=True)


def probe_host_seq_gap(
    broker: Broker,
    group: str,
    reorder_timeout: float,
    settle: float = 2.0,
) -> ProbeResult:
    """The Host must follow `group`. `reorder_timeout` is its configured Reorder Timeout (s).

    Two Edge Nodes send seq 0, 1, 3. One then sends the missing 2 at half the timeout;
    it must get no rebirth request. The other never does; it must get one after the
    timeout has elapsed, and not before.
    """
    result = ProbeResult("host-seq-gap")
    node = f"gap-{uuid.uuid4().hex[:6]}"
    filled = _ScriptedNode(broker, group, f"{node}-filled")
    missing = _ScriptedNode(broker, group, f"{node}-missing")
    try:
        for item in (filled, missing):
            item.birth()
        time.sleep(settle)  # let the Host process the births
        started = time.monotonic_ns()
        for item in (filled, missing):
            item.data(1)
            item.data(3)
        time.sleep(reorder_timeout / 2)
        filled.data(2)
        deadline = time.monotonic() + reorder_timeout / 2 + settle + 5
        while not missing.rebirths() and time.monotonic() < deadline:
            time.sleep(0.05)
        requests = missing.rebirths()
        if not requests:
            result.fail("host-reorder-no-rebirth", "no rebirth request for an unfilled seq gap")
        elif (requests[0] - started) / 1e9 < reorder_timeout * 0.9:
            result.fail(
                "host-reorder-too-early",
                f"rebirth request after {(requests[0] - started) / 1e9:.1f} s, "
                f"before the {reorder_timeout} s Reorder Timeout",
            )
        else:
            result.notes.append(f"rebirth after {(requests[0] - started) / 1e9:.1f} s")
        if filled.rebirths():
            result.fail("host-reorder-rebirth-after-fill", "rebirth request although seq 2 came")
    finally:
        filled.close()
        missing.close()
    return result
