"""Scenario files for the reference Edge Node simulator (YAML, validated by pydantic).

Besides a well-behaved session, a scenario can script protocol faults (births held
back, wrong bdSeq, stale NDEATH, faulty DATA, raw payloads) so tests can check that a
Host rejects them.
"""

from __future__ import annotations

import base64
import binascii
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationInfo,
    field_validator,
    model_validator,
)

from spbcheck.codec import (
    VALUE_TYPES,
    CodecError,
    DataType,
    Metric,
    Payload,
    Value,
    encode,
    property_from_json,
    value_from_json,
)
from spbcheck.topic import DEVICE_TYPES, MessageType, check_segment


def _datatype_name(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return DataType[value.upper()]
        except KeyError:
            raise ValueError(f"unknown datatype {value}") from None
    return value


def _carried(value: DataType) -> DataType:
    if value not in VALUE_TYPES:
        raise ValueError(f"spbcheck carries no {value.name} values")
    return value


ValueType = Annotated[DataType, BeforeValidator(_datatype_name), AfterValidator(_carried)]


def typed_value(name: str, datatype: DataType, raw: Any) -> Value:
    """The scenario's JSON form of a value, checked against the datatype it is sent as."""
    try:
        value = value_from_json(raw)
        encode(Payload(metrics=[Metric(name, datatype=datatype, value=value)]))
    except CodecError as error:
        raise ValueError(f"{name}: {error}") from error
    return value


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class MetricSpec(_Strict):
    name: str
    datatype: ValueType
    value: Any = None
    metadata: dict[str, Any] = Field(default_factory=dict[str, Any])
    properties: dict[str, Any] = Field(default_factory=dict[str, Any])
    alias: int | None = Field(default=None, ge=0)
    writable: bool = False
    #: How the node answers a write to it (see `NodeSimulator`); `ack` is a correct node.
    answer: Literal["ack", "none", "duplicate", "wrong-id", "wrong-value"] = "ack"
    #: Seconds before the answer goes out.
    answer_delay: float = Field(default=0, ge=0)

    @field_validator("properties")
    @classmethod
    def _properties(cls, raw: dict[str, Any]) -> dict[str, Any]:
        try:
            properties = {key: property_from_json(value) for key, value in raw.items()}
            encode(Payload(metrics=[Metric(properties=properties)]))
        except (CodecError, TypeError, OverflowError) as error:
            raise ValueError(f"invalid birth properties: {error}") from error
        return properties

    @field_validator("metadata")
    @classmethod
    def _metadata(cls, raw: dict[str, Any]) -> dict[str, Any]:
        encode(Payload(metrics=[Metric(metadata=raw)]))
        return raw

    @property
    def initial(self) -> Value:
        return typed_value(self.name, self.datatype, self.value)


class DeviceSpec(_Strict):
    id: str
    metrics: list[MetricSpec] = Field(default_factory=list[MetricSpec])

    @field_validator("id")
    @classmethod
    def _segment(cls, value: str) -> str:
        return check_segment(value, "device id")


class DataStep(_Strict):
    """NDATA or DDATA. The optional fields inject faults into this one message."""

    action: Literal["data"]
    device: str | None = None
    values: dict[str, Any]
    #: Publish with the MQTT retain flag.
    retain: bool = False
    #: False leaves out the payload and metric timestamps.
    timestamps: bool = True
    metric_timestamps: bool = True
    historical: bool = False
    #: Send these metrics as another datatype than their birth declared.
    datatypes: dict[str, ValueType] = Field(default_factory=dict[str, DataType])
    #: Send these metrics under another alias than their birth declared.
    aliases: dict[str, Annotated[int, Field(ge=0)]] = Field(default_factory=dict[str, int])


class SleepStep(_Strict):
    action: Literal["sleep"]
    seconds: float = Field(ge=0)


class SimpleStep(_Strict):
    action: Literal["rebirth", "reconnect", "die", "connect", "seq_skip", "ddeath", "dbirth"]
    device: str | None = None


class SessionStep(_Strict):
    """`nbirth` sends NBIRTH alone; `ndeath` sends NDEATH and stays connected.

    `bdseq` replaces the session's bdSeq in that one message."""

    action: Literal["nbirth", "ndeath"]
    bdseq: int | None = Field(default=None, ge=0, le=2**63 - 1)


class RawStep(_Strict):
    """Publishes the payload bytes unchanged on one of this node's topics."""

    action: Literal["raw"]
    type: MessageType
    device: str | None = None
    payload: bytes
    qos: int = Field(default=0, ge=0, le=2)
    retain: bool = False

    @field_validator("payload", mode="before")
    @classmethod
    def _payload(cls, value: Any, info: ValidationInfo) -> bytes:
        """`{base64: ...}`, or `{file: path}` relative to the scenario file."""
        if isinstance(value, dict) and len(value) == 1:  # pyright: ignore[reportUnknownArgumentType]
            form: dict[str, object] = value  # pyright: ignore[reportUnknownVariableType]
            if "base64" in form:
                try:
                    return base64.b64decode(str(form["base64"]), validate=True)
                except binascii.Error as error:
                    raise ValueError(f"payload is not base64: {error}") from error
            if "file" in form:
                context: dict[str, Any] = info.context or {}
                path = Path(context.get("base", ".")) / str(form["file"])
                try:
                    return path.read_bytes()
                except OSError as error:
                    raise ValueError(f"cannot read payload file: {error}") from error
        raise ValueError("payload must be {base64: ...} or {file: ...}")

    @model_validator(mode="after")
    def _topic(self) -> RawStep:
        if self.type is MessageType.STATE:
            raise ValueError("raw publishes on this node's topics; STATE is not one")
        if (self.type in DEVICE_TYPES) != (self.device is not None):
            raise ValueError(f"{self.type} {'needs' if self.device is None else 'takes no'} device")
        return self


Step = Annotated[
    DataStep | SleepStep | SimpleStep | SessionStep | RawStep, Field(discriminator="action")
]


class Scenario(_Strict):
    group: str
    node: str
    use_aliases: bool = True
    primary_host_id: str | None = None
    #: False connects without births, so steps can send DATA first or births on their own.
    births: bool = True
    node_metrics: list[MetricSpec] = Field(default_factory=list[MetricSpec])
    devices: list[DeviceSpec] = Field(default_factory=list[DeviceSpec])
    steps: list[Step] = Field(default_factory=list[Step])

    @field_validator("group", "node")
    @classmethod
    def _segment(cls, value: str) -> str:
        return check_segment(value, "group or node id")

    @model_validator(mode="after")
    def _references(self) -> Scenario:
        catalog: dict[str | None, dict[str, MetricSpec]] = {
            d.id: {m.name: m for m in d.metrics} for d in self.devices
        }
        if len(catalog) != len(self.devices):
            raise ValueError("device ids must be unique")
        catalog[None] = {m.name: m for m in self.node_metrics}
        for spec in [*self.node_metrics, *(m for d in self.devices for m in d.metrics)]:
            _ = spec.initial
        for step in self.steps:
            device = getattr(step, "device", None)
            if device is not None and device not in catalog:
                raise ValueError(f"step refers to unknown device {device}")
            if isinstance(step, DataStep):
                metrics = catalog[device]
                unknown = set(step.values) - set(metrics)
                if unknown:
                    raise ValueError(f"data step sets unknown metrics {sorted(unknown)}")
                stray = (set(step.datatypes) | set(step.aliases)) - set(step.values)
                if stray:
                    raise ValueError(f"data step changes metrics it does not send {sorted(stray)}")
                for name, raw in step.values.items():
                    typed_value(name, step.datatypes.get(name, metrics[name].datatype), raw)
        return self


def load_scenario(path: Path) -> Scenario:
    with path.open() as handle:
        data = yaml.safe_load(handle)
    return Scenario.model_validate(data, context={"base": path.parent})
