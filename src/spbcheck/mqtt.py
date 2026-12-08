"""MQTT 3.1.1 and 5.0 connections for the reference tools (paho-mqtt 2, callback API v2)."""

from __future__ import annotations

import os
import queue
import ssl
import threading
import time
import tomllib
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion, MQTTProtocolVersion
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode
from paho.mqtt.subscribeoptions import SubscribeOptions

from spbcheck.session import Message


class BrokerError(RuntimeError):
    """The broker could not be reached or refused the session."""


@dataclass(frozen=True)
class Broker:
    """Where and how to connect. `url` is mqtt://host[:port] or mqtts://host[:port]."""

    url: str = "mqtt://127.0.0.1:1883"
    username: str | None = None
    password: str | None = None
    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None
    insecure: bool = False

    def __post_init__(self) -> None:
        if bool(self.cert_file) != bool(self.key_file):
            raise BrokerError("cert_file and key_file must be set together")

    @property
    def host(self) -> str:
        return urlparse(self.url).hostname or "127.0.0.1"

    @property
    def tls(self) -> bool:
        scheme = urlparse(self.url).scheme
        if scheme not in ("mqtt", "mqtts", "tcp", "ssl"):
            raise BrokerError(f"unsupported broker URL scheme {scheme!r}")
        return scheme in ("mqtts", "ssl")

    @property
    def port(self) -> int:
        return urlparse(self.url).port or (8883 if self.tls else 1883)


def load_broker(
    profile: str | None = None,
    url: str | None = None,
    username: str | None = None,
    password_env: str | None = None,
    profiles_file: Path | None = None,
    ca_file: str | None = None,
    cert_file: str | None = None,
    key_file: str | None = None,
) -> Broker:
    """Build a broker from a profile in brokers.toml, overridden by explicit options."""
    values: dict[str, Any] = {}
    if profile is not None:
        path = profiles_file or Path(os.environ.get("SPBCHECK_BROKERS", "brokers.toml"))
        if not path.is_file():
            raise BrokerError(f"profile {profile!r} needs {path} (see brokers.example.toml)")
        with path.open("rb") as handle:
            profiles = tomllib.load(handle)
        if profile not in profiles:
            raise BrokerError(f"profile {profile!r} is not in {path}")
        values.update(profiles[profile])
    if url is not None:
        values["url"] = url
    if username is not None:
        values["username"] = username
    if password_env is not None:
        if password_env not in os.environ:
            raise BrokerError(f"environment variable {password_env} is not set")
        values["password"] = os.environ[password_env]
    if ca_file is not None:
        values["ca_file"] = ca_file
    if cert_file is not None:
        values["cert_file"] = cert_file
    if key_file is not None:
        values["key_file"] = key_file
    unknown = set(values) - {
        "url",
        "username",
        "password",
        "ca_file",
        "cert_file",
        "key_file",
        "insecure",
    }
    if unknown:
        raise BrokerError(f"unknown broker settings: {', '.join(sorted(unknown))}")
    return Broker(**values)


@dataclass(frozen=True)
class Will:
    topic: str
    payload: bytes
    qos: int = 0
    retain: bool = False


Handler = Callable[[Message], None]


def reconnect(
    open_session: Callable[[], None],
    stopped: Callable[[], bool],
    log: Callable[[str], None],
    delay: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Call `open_session` until it succeeds or `stopped()`; after a lost connection."""
    while not stopped():
        try:
            open_session()
            return
        except (BrokerError, OSError, TimeoutError) as error:
            log(f"reconnect failed: {error}")
            sleep(delay)


class Connection:
    """One clean MQTT session with a synchronous connect and subscribe.

    MQTT 3.1.1 by default. With `mqtt5=True` it uses MQTT 5.0 (Clean Start, Session
    Expiry 0) and subscribes with retain-as-published, so received messages keep the
    publisher's retain flag; that makes the retain rules checkable on live traffic.

    A connection is never reopened by paho: a Sparkplug client must choose its next
    Will (bdSeq, STATE timestamp) itself, so `on_lost` hands the loss to its owner,
    which opens a new connection.
    """

    def __init__(
        self,
        broker: Broker,
        client_id: str | None = None,
        timeout: float = 10.0,
        mqtt5: bool = False,
    ) -> None:
        self.broker = broker
        self.timeout = timeout
        self.mqtt5 = mqtt5
        self.client_id = client_id or f"spbcheck-{uuid.uuid4().hex[:12]}"
        if mqtt5:
            self._client = mqtt.Client(
                CallbackAPIVersion.VERSION2,
                client_id=self.client_id,
                protocol=MQTTProtocolVersion.MQTTv5,
            )
        else:
            self._client = mqtt.Client(
                CallbackAPIVersion.VERSION2,
                client_id=self.client_id,
                protocol=MQTTProtocolVersion.MQTTv311,
                clean_session=True,
            )
        if broker.username is not None:
            self._client.username_pw_set(broker.username, broker.password)
        if broker.tls:
            context = ssl.create_default_context(cafile=broker.ca_file)
            if broker.cert_file and broker.key_file:
                context.load_cert_chain(certfile=broker.cert_file, keyfile=broker.key_file)
            if broker.insecure:
                context.check_hostname = False
                context.verify_mode = ssl.CERT_NONE
            self._client.tls_set_context(context)  # pyright: ignore[reportUnknownMemberType]
        elif broker.ca_file or broker.cert_file:
            raise BrokerError("TLS files require an mqtts:// or ssl:// broker URL")
        self._connected = threading.Event()
        self._connect_result: ReasonCode | None = None
        self._subscribed: queue.Queue[int] = queue.Queue()
        self._handler: Handler | None = None
        self._lost: Callable[[], None] | None = None
        self._established = False
        self._closing = False
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_subscribe = self._on_subscribe
        self._client.on_message = self._on_message

    def on_message(self, handler: Handler) -> None:
        self._handler = handler

    def on_lost(self, handler: Callable[[], None]) -> None:
        """Called once, on its own thread, when an established connection drops unasked."""
        self._lost = handler

    def connect(self, will: Will | None = None) -> None:
        if will is not None:
            self._client.will_set(will.topic, will.payload, will.qos, will.retain)
        self._connected.clear()
        try:
            if self.mqtt5:
                properties = Properties(PacketTypes.CONNECT)
                properties.SessionExpiryInterval = 0
                self._client.connect(
                    self.broker.host,
                    self.broker.port,
                    keepalive=30,
                    clean_start=True,
                    properties=properties,
                )
            else:
                self._client.connect(self.broker.host, self.broker.port, keepalive=30)
        except OSError as error:
            raise BrokerError(f"cannot reach {self.broker.url}: {error}") from error
        self._client.loop_start()
        if not self._connected.wait(self.timeout):
            self.close(force=True)
            raise BrokerError(f"no CONNACK from {self.broker.url}")
        if self._connect_result is None or self._connect_result.is_failure:
            self.close(force=True)
            raise BrokerError(f"{self.broker.url} refused the connection: {self._connect_result}")
        self._established = True

    def subscribe(self, *filters: str, qos: int = 1) -> None:
        if self.mqtt5:
            options = SubscribeOptions(qos=qos, retainAsPublished=True)
            result, mid = self._client.subscribe([(item, options) for item in filters])
        else:
            result, mid = self._client.subscribe([(item, qos) for item in filters])
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise BrokerError(f"subscribe failed: {mqtt.error_string(result)}")
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                acked = self._subscribed.get(timeout=max(0.0, deadline - time.monotonic()))
            except queue.Empty:
                raise BrokerError(f"no SUBACK for {filters}") from None
            if acked == mid:
                return

    def publish(
        self, topic: str, payload: bytes, qos: int = 0, retain: bool = False, wait: bool = True
    ) -> None:
        """Publish. Use `wait=False` from message callbacks, which run on the network thread."""
        info = self._client.publish(topic, payload, qos, retain)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise BrokerError(f"publish to {topic} failed: {mqtt.error_string(info.rc)}")
        if not wait:
            return
        info.wait_for_publish(self.timeout)
        if not info.is_published():
            raise BrokerError(f"publish to {topic} did not complete")

    def close(self, force: bool = False) -> None:
        """Disconnect. `force=True` drops the socket so the broker sends the Will."""
        self._closing = True
        if force:
            sock = self._client.socket()
            if sock is not None:
                sock.close()
        else:
            self._client.disconnect()
        self._client.loop_stop()

    @property
    def connected(self) -> bool:
        return self._client.is_connected()

    # -- paho callbacks --------------------------------------------------

    def _on_connect(
        self, _client: mqtt.Client, _userdata: Any, _flags: Any, reason: ReasonCode, _props: Any
    ) -> None:
        self._connect_result = reason
        self._connected.set()

    def _on_disconnect(
        self, _client: mqtt.Client, _userdata: Any, _flags: Any, _reason: ReasonCode, _props: Any
    ) -> None:
        self._connected.clear()
        if self._closing or not self._established:
            return
        self._closing = True
        # Stop paho from reconnecting with the old Will; the owner opens a new connection.
        self._client.loop_stop()
        if self._lost is not None:
            threading.Thread(target=self._lost, daemon=True).start()

    def _on_subscribe(
        self, _client: mqtt.Client, _userdata: Any, mid: int, reasons: list[ReasonCode], _props: Any
    ) -> None:
        if all(not reason.is_failure for reason in reasons):
            self._subscribed.put(mid)

    def _on_message(self, _client: mqtt.Client, _userdata: Any, msg: mqtt.MQTTMessage) -> None:
        received = time.time_ns()
        if self._handler is not None:
            self._handler(
                Message(
                    msg.topic,
                    bytes(msg.payload),
                    msg.qos,
                    bool(msg.retain),
                    received,
                    retain_as_published=self.mqtt5,
                )
            )
