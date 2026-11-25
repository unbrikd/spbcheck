"""How the reference tools reconnect after a lost connection."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import ClassVar

import pytest

from spbcheck import host as host_module
from spbcheck.codec import decode
from spbcheck.host import Host
from spbcheck.mqtt import Broker, BrokerError, Connection, Handler, Will, reconnect
from spbcheck.node_sim import NodeSimulator
from spbcheck.scenario import Scenario


def test_reconnect_retries_until_the_session_opens() -> None:
    attempts: list[int] = []
    logged: list[str] = []
    waits: list[float] = []

    def open_session() -> None:
        attempts.append(len(attempts))
        if len(attempts) < 3:
            raise BrokerError("broker is down")

    reconnect(open_session, lambda: False, logged.append, delay=0.5, sleep=waits.append)
    assert len(attempts) == 3
    assert waits == [0.5, 0.5]
    assert logged == ["reconnect failed: broker is down"] * 2


def test_reconnect_gives_up_once_stopped() -> None:
    attempts: list[int] = []

    def open_session() -> None:
        attempts.append(1)
        raise TimeoutError("primary host is not online")

    stopped = iter([False, False, True])
    reconnect(open_session, lambda: next(stopped), lambda _text: None, sleep=lambda _s: None)
    assert len(attempts) == 2


class _FakeConnection(Connection):
    """A connection without a broker: `down` refuses CONNECT, `drop()` loses it unasked."""

    made: ClassVar[list[_FakeConnection]] = []
    down: ClassVar[bool] = False
    wills: ClassVar[list[Will | None]] = []
    drop_on_publish: ClassVar[int | None] = None  # the connection (by index) lost after a publish

    def __init__(self, broker: Broker, client_id: str | None = None, mqtt5: bool = False) -> None:
        # No broker client: the base class's constructor would create one.
        self._open = False
        self._lost_handler: Callable[[], None] | None = None
        _FakeConnection.made.append(self)

    def on_message(self, handler: Handler) -> None:
        pass

    def on_lost(self, handler: Callable[[], None]) -> None:
        self._lost_handler = handler

    def connect(self, will: Will | None = None) -> None:
        if _FakeConnection.down:
            raise BrokerError("broker is down")
        _FakeConnection.wills.append(will)
        self._open = True

    def subscribe(self, *filters: str, qos: int = 1) -> None:
        pass

    def publish(
        self, topic: str, payload: bytes, qos: int = 0, retain: bool = False, wait: bool = True
    ) -> None:
        if _FakeConnection.made.index(self) == _FakeConnection.drop_on_publish:
            self.drop()

    def close(self, force: bool = False) -> None:
        self._open = False

    def drop(self) -> None:
        self._open = False
        assert self._lost_handler is not None
        self._lost_handler()

    @property
    def connected(self) -> bool:
        return self._open


@pytest.fixture
def fake_connections() -> type[_FakeConnection]:
    _FakeConnection.made, _FakeConnection.wills = [], []
    _FakeConnection.down, _FakeConnection.drop_on_publish = False, None
    return _FakeConnection


def test_a_host_runs_one_reconnect_loop_until_a_connection_stays_up(
    fake_connections: type[_FakeConnection], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(host_module, "Connection", fake_connections)
    logged: list[str] = []
    host = Host(Broker(), host_id="h", log=logged.append)
    host.start()
    # The first reconnect is lost again right after its online STATE: that loss is ignored
    # (a loop is running), so the loop itself must see it and go on.
    fake_connections.drop_on_publish = 1
    fake_connections.made[0].drop()
    assert len(fake_connections.made) == 3
    assert fake_connections.made[2].connected
    assert logged == ["connection lost; reconnecting", "reconnected"]


def test_a_connect_step_during_a_reconnect_loop_opens_one_session(
    fake_connections: type[_FakeConnection],
) -> None:
    scenario = Scenario.model_validate({"group": "g", "node": "n", "devices": [], "steps": []})
    simulator = NodeSimulator(Broker(), scenario, connection=fake_connections)
    simulator.connect()
    fake_connections.down = True
    lost = threading.Thread(target=fake_connections.made[0].drop)
    lost.start()  # the reconnect loop now waits a second between refused attempts
    time.sleep(0.2)
    simulator.disconnect(crash=True)  # a `die` step, then a `connect` step
    fake_connections.down = False
    simulator.connect()
    lost.join(timeout=5)
    assert not lost.is_alive()
    bdseqs = [decode(will.payload).metrics[0].value for will in fake_connections.wills if will]
    assert bdseqs == [0, 1], "the old loop must not open a second session with the same bdSeq"
    simulator.disconnect()
