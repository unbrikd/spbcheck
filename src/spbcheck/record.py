"""Record what a node-simulator scenario puts on the wire, without a broker.

`spbcheck record` writes one JSON line per message a Host would receive: topic, payload
(base64), QoS and retain flag, including the NDEATH Will a broker publishes when the
simulator drops its connection. A Host implementation can replay these recordings in its
unit tests. The clock is fixed: it starts at `START_MS`, advances 1 ms per reading and
by the scenario's sleep steps, so a recording is the same on every run.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path

from spbcheck.mqtt import Broker, Connection, Handler, Will
from spbcheck.node_sim import NodeSimulator
from spbcheck.scenario import Scenario
from spbcheck.session import Message

#: 2023-11-14T22:13:20Z in ms: the first timestamp of every recording.
START_MS = 1_700_000_000_000


class _Wire(Connection):
    """A connection that appends every publish to `messages`, and the Will on a crash. It
    keeps the message handler, so a caller can hand the node messages."""

    def __init__(self, messages: list[Message]) -> None:
        # No broker client: the base class's constructor would create one.
        self.messages = messages
        self.will: Will | None = None
        self.handler: Handler | None = None
        self._open = False

    def on_message(self, handler: Handler) -> None:
        self.handler = handler

    def connect(self, will: Will | None = None) -> None:
        self.will, self._open = will, True

    def subscribe(self, *filters: str, qos: int = 1) -> None:
        pass

    def publish(
        self, topic: str, payload: bytes, qos: int = 0, retain: bool = False, wait: bool = True
    ) -> None:
        self.messages.append(Message(topic, payload, qos, retain, retain_as_published=True))

    def close(self, force: bool = False) -> None:
        if force and self.will is not None:
            self.publish(self.will.topic, self.will.payload, self.will.qos, self.will.retain)
        self._open = False

    @property
    def connected(self) -> bool:
        return self._open


def record(scenario: Scenario) -> list[Message]:
    """The messages the scenario publishes, in order."""
    if scenario.primary_host_id:
        raise ValueError("a recording has no Primary Host: remove primary_host_id")
    messages: list[Message] = []
    now = [START_MS]

    def clock() -> int:
        now[0] += 1
        return now[0]

    def sleep(seconds: float) -> None:
        now[0] += round(seconds * 1000)

    NodeSimulator(
        Broker(),
        scenario,
        clock=clock,
        connection=lambda _broker, _client_id: _Wire(messages),
        sleep=sleep,
    ).run()
    return messages


def to_jsonl(messages: list[Message]) -> str:
    return "".join(
        json.dumps(
            {
                "topic": m.topic,
                "payload": base64.b64encode(m.payload).decode("ascii"),
                "qos": m.qos,
                "retain": m.retain,
            }
        )
        + "\n"
        for m in messages
    )


def write(scenario: Scenario, path: Path) -> None:
    path.write_text(to_jsonl(record(scenario)), encoding="utf-8")
