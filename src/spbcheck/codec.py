"""Sparkplug B payload model and protobuf codec, independent of Eclipse Tahu.

It uses only the specification's `sparkplug_b.proto`.
Value encoding follows Sparkplug 3.0 section 6.4.16: signed integers travel as
two's complement in the unsigned protobuf field of their width.
"""

from __future__ import annotations

import base64
import math
import struct
import tomllib
from dataclasses import dataclass, field, fields
from enum import IntEnum
from pathlib import Path
from typing import Any

from google.protobuf.message import DecodeError

from spbcheck.proto import sparkplug_b_pb2 as pb


class DataType(IntEnum):
    UNKNOWN = 0
    INT8 = 1
    INT16 = 2
    INT32 = 3
    INT64 = 4
    UINT8 = 5
    UINT16 = 6
    UINT32 = 7
    UINT64 = 8
    FLOAT = 9
    DOUBLE = 10
    BOOLEAN = 11
    STRING = 12
    DATETIME = 13
    TEXT = 14
    UUID = 15
    DATASET = 16
    BYTES = 17
    FILE = 18
    TEMPLATE = 19
    INT8ARRAY = 22
    INT16ARRAY = 23
    INT32ARRAY = 24
    INT64ARRAY = 25
    UINT8ARRAY = 26
    UINT16ARRAY = 27
    UINT32ARRAY = 28
    UINT64ARRAY = 29
    FLOATARRAY = 30
    DOUBLEARRAY = 31
    BOOLEANARRAY = 32
    STRINGARRAY = 33
    DATETIMEARRAY = 34


#: Valid Sparkplug metric datatypes spbcheck does not carry: `decode` keeps such a metric
#: with `unsupported` set and does not read or check its value.
UNSUPPORTED_TYPES = frozenset({DataType.DATASET, DataType.FILE, DataType.TEMPLATE})

ARRAY_TYPES = frozenset(t for t in DataType if t >= DataType.INT8ARRAY)

#: Every datatype spbcheck reads and writes values of.
VALUE_TYPES = frozenset(DataType) - {DataType.UNKNOWN} - UNSUPPORTED_TYPES

SCALAR_TYPES = VALUE_TYPES - ARRAY_TYPES

#: Fixed-width arrays (Sparkplug 3.0, 6.4.16, Array Types): the element's datatype and its
#: little-endian `struct` format. BooleanArray and StringArray have their own forms.
_ARRAY_ELEMENTS: dict[DataType, tuple[DataType, str]] = {
    DataType.INT8ARRAY: (DataType.INT8, "b"),
    DataType.INT16ARRAY: (DataType.INT16, "h"),
    DataType.INT32ARRAY: (DataType.INT32, "i"),
    DataType.INT64ARRAY: (DataType.INT64, "q"),
    DataType.UINT8ARRAY: (DataType.UINT8, "B"),
    DataType.UINT16ARRAY: (DataType.UINT16, "H"),
    DataType.UINT32ARRAY: (DataType.UINT32, "I"),
    DataType.UINT64ARRAY: (DataType.UINT64, "Q"),
    DataType.FLOATARRAY: (DataType.FLOAT, "f"),
    DataType.DOUBLEARRAY: (DataType.DOUBLE, "d"),
    DataType.DATETIMEARRAY: (DataType.DATETIME, "Q"),
}

_INT_RANGES: dict[DataType, tuple[int, int]] = {
    DataType.INT8: (-(2**7), 2**7 - 1),
    DataType.INT16: (-(2**15), 2**15 - 1),
    DataType.INT32: (-(2**31), 2**31 - 1),
    DataType.INT64: (-(2**63), 2**63 - 1),
    DataType.UINT8: (0, 2**8 - 1),
    DataType.UINT16: (0, 2**16 - 1),
    DataType.UINT32: (0, 2**32 - 1),
    DataType.UINT64: (0, 2**64 - 1),
    DataType.DATETIME: (0, 2**64 - 1),
}
_INT32_FIELD = {
    DataType.INT8,
    DataType.INT16,
    DataType.INT32,
    DataType.UINT8,
    DataType.UINT16,
    DataType.UINT32,
}
_STRING_TYPES = {DataType.STRING, DataType.TEXT, DataType.UUID}

#: An array's elements: ints, floats (Float/DoubleArray), bools or strs; DateTimeArray
#: holds epoch milliseconds.
ArrayValue = list[int] | list[float] | list[bool] | list[str]

Value = int | float | bool | str | bytes | ArrayValue | None


@dataclass(frozen=True)
class DecodeLimits:
    """Decode limits you choose, not Sparkplug rules: they bound what one received
    message may cost. There are none by default; `load_limits` reads them from a file.

    - `frame`: encoded payload size in bytes.
    - `metrics`: metrics in the payload.
    - `properties`: keys in one PropertySet.
    - `depth`: PropertySet nesting; a metric's own properties are depth 1.
    - `value_bytes`: UTF-8 bytes of any string value, or bytes of any bytes value (arrays
      included), in metrics, properties, `uuid` and `body`.
    - `name_bytes`: UTF-8 bytes of a metric name or property key.
    """

    frame: int
    metrics: int
    properties: int
    depth: int
    value_bytes: int
    name_bytes: int


def load_limits(path: Path) -> DecodeLimits:
    """Read decode limits from a TOML file that sets every `DecodeLimits` field to a
    positive integer, e.g. `frame = 262144`. Raises ValueError on any other content."""
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        raise ValueError(f"{path}: {error}") from error
    names = [item.name for item in fields(DecodeLimits)]
    missing = [name for name in names if name not in document]
    unknown = sorted(set(document) - set(names))
    if missing:
        raise ValueError(f"{path}: missing {', '.join(missing)}")
    if unknown:
        raise ValueError(f"{path}: unknown {', '.join(unknown)}")
    for name in names:
        value = document[name]
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise ValueError(f"{path}: {name} must be a positive integer, not {value!r}")
    return DecodeLimits(**document)


class CodecError(ValueError):
    """The payload or metric cannot be represented or decoded."""


@dataclass
class Metric:
    name: str | None = None
    alias: int | None = None
    datatype: DataType | None = None
    value: Value = None
    timestamp: int | None = None
    is_null: bool = False
    is_historical: bool = False
    is_transient: bool = False
    properties: dict[str, Any] = field(default_factory=dict[str, Any])
    #: A datatype in UNSUPPORTED_TYPES: the value was not read (`value` stays None).
    unsupported: bool = False
    #: Decoder facts used by the session checks; not part of the value model.
    datatype_on_wire: bool = field(default=False, compare=False, repr=False)
    #: Property key -> (PropertyValue.type or None if absent, value field name or None).
    property_wire: dict[str, tuple[int | None, str | None]] = field(
        default_factory=dict[str, tuple[int | None, str | None]], compare=False, repr=False
    )


@dataclass
class Payload:
    timestamp: int | None = None
    seq: int | None = None
    uuid: str | None = None
    body: bytes | None = None
    metrics: list[Metric] = field(default_factory=list[Metric])


def _check_int(datatype: DataType, value: Value) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CodecError(f"{datatype.name} needs an int, got {type(value).__name__}")
    low, high = _INT_RANGES[datatype]
    if not low <= value <= high:
        raise CodecError(f"{value} is outside {datatype.name} [{low}, {high}]")
    return value


def _signed(raw: int, bits: int) -> int:
    raw &= (1 << bits) - 1
    return raw - (1 << bits) if raw >> (bits - 1) else raw


_BITS = {DataType.INT8: 8, DataType.INT16: 16, DataType.INT32: 32, DataType.INT64: 64}


def _encode_array(datatype: DataType, value: Value) -> bytes:
    """An array's `bytes_value` (Sparkplug 3.0, 6.4.16, Array Types)."""
    if not isinstance(value, list):
        raise CodecError(f"{datatype.name} needs a list")
    items: list[Any] = value
    if datatype is DataType.BOOLEANARRAY:
        if not all(isinstance(item, bool) for item in items):
            raise CodecError("BooleanArray needs bools")
        bits = bytearray((len(items) + 7) // 8)
        for index, item in enumerate(items):
            if item:
                bits[index // 8] |= 0x80 >> (index % 8)
        return struct.pack("<I", len(items)) + bytes(bits)
    if datatype is DataType.STRINGARRAY:
        if not all(isinstance(item, str) for item in items):
            raise CodecError("StringArray needs strs")
        if any("\0" in item for item in items):
            raise CodecError("a StringArray string can't contain NUL")
        return b"".join(item.encode("utf-8") + b"\0" for item in items)
    element, form = _ARRAY_ELEMENTS[datatype]
    try:
        if element in _INT_RANGES:
            numbers: list[int | float] = [_check_int(element, item) for item in items]
        elif all(isinstance(item, int | float) and not isinstance(item, bool) for item in items):
            numbers = [float(item) for item in items]
        else:
            raise CodecError(f"{datatype.name} needs numbers")
        return struct.pack(f"<{len(numbers)}{form}", *numbers)
    except OverflowError as error:
        raise CodecError(f"{datatype.name}: {error}") from error


def _decode_array(datatype: DataType, data: bytes) -> ArrayValue:
    if datatype is DataType.BOOLEANARRAY:
        if len(data) < 4:
            raise CodecError("BooleanArray has no 4-byte count")
        (count,) = struct.unpack_from("<I", data)
        size = 4 + (count + 7) // 8
        if len(data) != size:
            raise CodecError(f"BooleanArray of {count} values needs {size} bytes, has {len(data)}")
        return [bool(data[4 + i // 8] & (0x80 >> (i % 8))) for i in range(count)]
    if datatype is DataType.STRINGARRAY:
        if not data:
            return []
        if not data.endswith(b"\0"):
            raise CodecError("StringArray does not end with a NUL")
        try:
            return [part.decode("utf-8") for part in data[:-1].split(b"\0")]
        except UnicodeDecodeError as error:
            raise CodecError(f"StringArray is not UTF-8: {error}") from error
    form = _ARRAY_ELEMENTS[datatype][1]
    width = struct.calcsize(form)
    if len(data) % width:
        raise CodecError(f"{datatype.name} of {len(data)} bytes is not whole {width}-byte values")
    return list(struct.unpack(f"<{len(data) // width}{form}", data))


def _encode_value(target: pb.Payload.Metric, datatype: DataType, value: Value) -> None:
    if datatype in _INT_RANGES:
        number = _check_int(datatype, value)
        if datatype in _INT32_FIELD:
            target.int_value = number & 0xFFFFFFFF
        else:
            target.long_value = number & 0xFFFFFFFFFFFFFFFF
    elif datatype in (DataType.FLOAT, DataType.DOUBLE):
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise CodecError(f"{datatype.name} needs a number")
        if datatype is DataType.FLOAT:
            target.float_value = float(value)
        else:
            target.double_value = float(value)
    elif datatype is DataType.BOOLEAN:
        if not isinstance(value, bool):
            raise CodecError("Boolean needs a bool")
        target.boolean_value = value
    elif datatype in _STRING_TYPES:
        if not isinstance(value, str):
            raise CodecError(f"{datatype.name} needs a str")
        target.string_value = value
    elif datatype is DataType.BYTES:
        if not isinstance(value, bytes):
            raise CodecError("Bytes needs bytes")
        target.bytes_value = value
    elif datatype in ARRAY_TYPES:
        target.bytes_value = _encode_array(datatype, value)
    else:
        raise CodecError(f"datatype {datatype.name} is not supported by spbcheck")


def _decode_value(source: pb.Payload.Metric, datatype: DataType) -> Value:
    kind = source.WhichOneof("value")
    if kind is None or kind == "extension_value":
        raise CodecError(f"metric {source.name!r} has no value and is not null")
    if datatype in _INT_RANGES:
        # Accept both integer fields: Tahu C v1.0.21 puts UInt32 in long_value.
        if kind == "int_value":
            raw = source.int_value
        elif kind == "long_value":
            raw = source.long_value
        else:
            raise CodecError(f"{datatype.name} metric carries {kind}")
        if datatype in _BITS:
            return _signed(raw, _BITS[datatype])
        value = raw
        _check_int(datatype, value)
        return value
    expected = {
        DataType.FLOAT: "float_value",
        DataType.DOUBLE: "double_value",
        DataType.BOOLEAN: "boolean_value",
        DataType.BYTES: "bytes_value",
    }.get(datatype, "string_value" if datatype in _STRING_TYPES else None)
    if datatype in ARRAY_TYPES:
        expected = "bytes_value"
    if expected is None:
        raise CodecError(f"datatype {datatype.name} is not supported by spbcheck")
    if kind != expected:
        raise CodecError(f"{datatype.name} metric carries {kind}, expected {expected}")
    if datatype in ARRAY_TYPES:
        return _decode_array(datatype, source.bytes_value)
    result: Value = getattr(source, kind)
    return result


def _encode_property(target: pb.Payload.PropertyValue, value: Any) -> None:
    if isinstance(value, bool):
        target.type = DataType.BOOLEAN
        target.boolean_value = value
    elif isinstance(value, int):
        target.type = DataType.INT64
        target.long_value = value & 0xFFFFFFFFFFFFFFFF
    elif isinstance(value, float):
        target.type = DataType.DOUBLE
        target.double_value = value
    elif isinstance(value, str):
        target.type = DataType.STRING
        target.string_value = value
    else:
        raise CodecError(f"unsupported property value {value!r}")


def _decode_property(source: pb.Payload.PropertyValue) -> Any:
    if source.is_null:
        return None
    kind = source.WhichOneof("value")
    if kind is None or kind in ("propertyset_value", "propertysets_value", "extension_value"):
        return None
    raw = getattr(source, kind)
    datatype = DataType(source.type) if source.type in DataType._value2member_map_ else None
    if datatype is not None and datatype in _BITS and isinstance(raw, int):
        return _signed(raw, _BITS[datatype])
    return raw


def encode(payload: Payload, *, strip_datatypes: bool = False) -> bytes:
    """Encode a payload.

    `strip_datatypes` leaves datatypes out of the wire form, as Sparkplug 3.0 asks for
    DATA and CMD messages (a SHOULD NOT: datatypes belong in births). The value is still
    checked against `Metric.datatype`.
    """
    message = pb.Payload()
    if payload.timestamp is not None:
        message.timestamp = payload.timestamp
    if payload.seq is not None:
        message.seq = payload.seq
    if payload.uuid is not None:
        message.uuid = payload.uuid
    if payload.body is not None:
        message.body = payload.body
    for metric in payload.metrics:
        target = message.metrics.add()
        if metric.name is not None:
            target.name = metric.name
        if metric.alias is not None:
            target.alias = metric.alias
        if metric.timestamp is not None:
            target.timestamp = metric.timestamp
        if metric.datatype is not None and not strip_datatypes:
            target.datatype = metric.datatype
        if metric.is_historical:
            target.is_historical = True
        if metric.is_transient:
            target.is_transient = True
        for key, value in metric.properties.items():
            target.properties.keys.append(key)
            _encode_property(target.properties.values.add(), value)
        if metric.unsupported:
            raise CodecError(f"metric {metric.name!r} is unsupported: it has no value to encode")
        if metric.is_null or metric.value is None:
            target.is_null = True
        else:
            if metric.datatype is None:
                raise CodecError(f"metric {metric.name!r} has a value but no datatype")
            _encode_value(target, metric.datatype, metric.value)
    return message.SerializeToString()


def _check_limits(data: bytes, message: pb.Payload, limits: DecodeLimits) -> None:
    def text(value: str | bytes, what: str, limit: int) -> None:
        size = len(value.encode("utf-8") if isinstance(value, str) else value)
        if size > limit:
            raise CodecError(f"{what} is {size} bytes, limit {limit}")

    def property_set(source: pb.Payload.PropertySet, depth: int, where: str) -> None:
        if depth > limits.depth:
            raise CodecError(f"{where}: PropertySet depth {depth}, limit {limits.depth}")
        if len(source.keys) > limits.properties:
            raise CodecError(f"{where}: {len(source.keys)} properties, limit {limits.properties}")
        for key, value in zip(source.keys, source.values, strict=False):
            text(key, f"{where}: property key", limits.name_bytes)
            kind = value.WhichOneof("value")
            if kind == "string_value":
                text(value.string_value, f"{where}: property {key}", limits.value_bytes)
            elif kind == "propertyset_value":
                property_set(value.propertyset_value, depth + 1, f"{where}/{key}")
            elif kind == "propertysets_value":
                for item in value.propertysets_value.propertyset:
                    property_set(item, depth + 1, f"{where}/{key}")

    if len(data) > limits.frame:
        raise CodecError(f"payload is {len(data)} bytes, limit {limits.frame}")
    if len(message.metrics) > limits.metrics:
        raise CodecError(f"{len(message.metrics)} metrics, limit {limits.metrics}")
    text(message.uuid, "uuid", limits.value_bytes)
    text(message.body, "body", limits.value_bytes)
    for index, metric in enumerate(message.metrics):
        where = metric.name or f"metric {index}"
        text(metric.name, f"{where}: name", limits.name_bytes)
        kind = metric.WhichOneof("value")
        if kind == "string_value":
            text(metric.string_value, f"{where}: value", limits.value_bytes)
        elif kind == "bytes_value":
            text(metric.bytes_value, f"{where}: value", limits.value_bytes)
        if metric.HasField("properties"):
            property_set(metric.properties, 1, where)


def decode(
    data: bytes,
    datatypes: dict[int | str, DataType] | None = None,
    limits: DecodeLimits | None = None,
    untyped: bool = False,
) -> Payload:
    """Decode a payload.

    Sparkplug requires datatypes only in births, so `datatypes` maps aliases (int) and
    names (str) to their birth types for every other message. With `limits`, a
    payload over any limit is rejected as a whole; the frame size is checked before
    parsing. `untyped` keeps a metric whose datatype is unknown,
    without its value, instead of rejecting the payload: for DATA that arrives before
    its birth, whose seq and timestamps a Host still reads.
    """
    if limits is not None and len(data) > limits.frame:
        raise CodecError(f"payload is {len(data)} bytes, limit {limits.frame}")
    message = pb.Payload()
    try:
        message.ParseFromString(data)
    except DecodeError as error:
        raise CodecError(f"not a Sparkplug B payload: {error}") from error
    if limits is not None:
        _check_limits(data, message, limits)
    payload = Payload(
        timestamp=message.timestamp if message.HasField("timestamp") else None,
        seq=message.seq if message.HasField("seq") else None,
        uuid=message.uuid if message.HasField("uuid") else None,
        body=message.body if message.HasField("body") else None,
    )
    known = datatypes or {}
    for source in message.metrics:
        alias = source.alias if source.HasField("alias") else None
        if source.HasField("datatype"):
            if source.datatype not in DataType._value2member_map_:
                raise CodecError(f"unknown datatype {source.datatype}")
            datatype: DataType | None = DataType(source.datatype)
        else:
            datatype = known.get(alias) if alias is not None else None
            if datatype is None and source.HasField("name"):
                datatype = known.get(source.name)
        properties = {
            key: _decode_property(value)
            for key, value in zip(source.properties.keys, source.properties.values, strict=False)
        }
        if len(source.properties.keys) != len(source.properties.values):
            raise CodecError("property keys and values differ in length")
        metric = Metric(
            name=source.name if source.HasField("name") else None,
            alias=alias,
            datatype=datatype,
            timestamp=source.timestamp if source.HasField("timestamp") else None,
            is_null=source.is_null,
            is_historical=source.is_historical,
            is_transient=source.is_transient,
            properties=properties,
            datatype_on_wire=source.HasField("datatype"),
            property_wire={
                key: (
                    value.type if value.HasField("type") else None,
                    "is_null" if value.is_null else value.WhichOneof("value"),
                )
                for key, value in zip(source.properties.keys, source.properties.values, strict=True)
            },
        )
        if source.is_null and source.WhichOneof("value") is not None:
            raise CodecError(f"metric {metric.name or alias!r} is null but carries a value")
        if not source.is_null:
            if datatype is None:
                if not untyped:
                    raise CodecError(f"metric {metric.name or alias!r} has no known datatype")
            elif datatype in UNSUPPORTED_TYPES:
                metric.unsupported = True
            else:
                metric.value = _decode_value(source, datatype)
        payload.metrics.append(metric)
    return payload


def value_to_json(value: Value) -> Any:
    """JSON form used by golden files and recordings; an array is a list of these forms."""
    if isinstance(value, list):
        return [value_to_json(item) for item in value]
    if isinstance(value, bytes):
        return {"base64": base64.b64encode(value).decode()}
    if isinstance(value, float) and not math.isfinite(value):
        return {"float": "nan" if math.isnan(value) else ("inf" if value > 0 else "-inf")}
    return value


def value_from_json(value: Any) -> Value:
    if isinstance(value, list):
        items: list[Any] = [value_from_json(item) for item in value]  # pyright: ignore[reportUnknownVariableType]
        if any(isinstance(item, list | bytes) or item is None for item in items):
            raise CodecError(f"an array holds only numbers, bools and strings: {value!r}")
        return items
    if isinstance(value, dict):
        form: dict[str, object] = value  # type: ignore[assignment]
        if "base64" in form:
            return base64.b64decode(str(form["base64"]))
        if "float" in form:
            return float(str(form["float"]))
        raise CodecError(f"unknown JSON value form {value!r}")
    if value is None or isinstance(value, int | float | str):
        return value
    raise CodecError(f"unsupported JSON value {value!r}")


def payload_to_json(payload: Payload) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key in ("timestamp", "seq", "uuid"):
        if getattr(payload, key) is not None:
            result[key] = getattr(payload, key)
    if payload.body is not None:
        result["body"] = value_to_json(payload.body)
    metrics: list[dict[str, Any]] = []
    for metric in payload.metrics:
        item: dict[str, Any] = {}
        if metric.name is not None:
            item["name"] = metric.name
        if metric.alias is not None:
            item["alias"] = metric.alias
        if metric.datatype is not None:
            item["datatype"] = metric.datatype.name
        if metric.timestamp is not None:
            item["timestamp"] = metric.timestamp
        if metric.is_null:
            item["is_null"] = True
        elif metric.unsupported:
            item["unsupported"] = True
        else:
            item["value"] = value_to_json(metric.value)
        for flag in ("is_historical", "is_transient"):
            if getattr(metric, flag):
                item[flag] = True
        if metric.properties:
            item["properties"] = {k: value_to_json(v) for k, v in metric.properties.items()}
        metrics.append(item)
    result["metrics"] = metrics
    return result


def payload_from_json(data: dict[str, Any]) -> Payload:
    body = data.get("body")
    payload = Payload(
        timestamp=data.get("timestamp"),
        seq=data.get("seq"),
        uuid=data.get("uuid"),
        body=value_from_json(body) if body is not None else None,  # type: ignore[arg-type]
    )
    for item in data.get("metrics", []):
        datatype = DataType[item["datatype"]] if "datatype" in item else None
        payload.metrics.append(
            Metric(
                name=item.get("name"),
                alias=item.get("alias"),
                datatype=datatype,
                value=value_from_json(item.get("value")),
                timestamp=item.get("timestamp"),
                is_null=bool(item.get("is_null", False)),
                is_historical=bool(item.get("is_historical", False)),
                is_transient=bool(item.get("is_transient", False)),
                properties={k: value_from_json(v) for k, v in item.get("properties", {}).items()},
                unsupported=bool(item.get("unsupported", False)),
            )
        )
    return payload
