"""Golden Sparkplug payloads for cross-checking other implementations (Tahu, or any
encoder and decoder; see docs/golden.md).

Each case is a `<name>.bin` protobuf payload and a `<name>.json` expected decode.
Invalid cases have only `<name>.bin` and an entry in `invalid.json` with the reason.
Cases in `structured/` include a complete Template definition and instance.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

from spbcheck.codec import (
    DataType,
    DecodeLimits,
    Metric,
    Payload,
    Typed,
    decode,
    encode,
    payload_to_json,
)
from spbcheck.proto import sparkplug_b_pb2 as pb

T = 1_700_000_000_000  # fixed timestamp keeps the files reproducible

_SCALARS: dict[DataType, list[tuple[str, object]]] = {
    DataType.INT8: [("min", -128), ("max", 127), ("neg1", -1)],
    DataType.INT16: [("min", -32768), ("max", 32767)],
    DataType.INT32: [("min", -(2**31)), ("max", 2**31 - 1)],
    DataType.INT64: [("min", -(2**63)), ("max", 2**63 - 1)],
    DataType.UINT8: [("max", 255)],
    DataType.UINT16: [("max", 65535)],
    DataType.UINT32: [("max", 2**32 - 1)],
    DataType.UINT64: [("max", 2**64 - 1), ("zero", 0)],
    DataType.FLOAT: [("pi", 3.140000104904175), ("nan", math.nan), ("neg_inf", -math.inf)],
    DataType.DOUBLE: [("pi", math.pi), ("inf", math.inf), ("neg_zero", -0.0)],
    DataType.BOOLEAN: [("true", True), ("false", False)],
    DataType.STRING: [("empty", ""), ("utf8", "Grüße ✓")],
    DataType.DATETIME: [("epoch", 0), ("t", T)],
    DataType.TEXT: [("text", "line1\nline2")],
    DataType.UUID: [("uuid", "123e4567-e89b-12d3-a456-426614174000")],
    DataType.BYTES: [("empty", b""), ("bytes", b"\x00\x01\xfe\xff")],
}

#: Array cases, named `array_<element>_<label>`. `spec` cases are the examples of Sparkplug
#: 3.0, 6.4.16, where they are right; the edges cover each element's range and the packing.
_ARRAYS: dict[DataType, list[tuple[str, list[object]]]] = {
    DataType.INT8ARRAY: [("edges", [-128, -23, -1, 0, 127]), ("empty", [])],
    DataType.INT16ARRAY: [("spec", [-30000, 30000]), ("edges", [-32768, 32767])],
    DataType.INT32ARRAY: [("spec", [-1, 315338746]), ("edges", [-(2**31), 2**31 - 1])],
    DataType.INT64ARRAY: [
        ("spec", [-4270929666821191986, -3601064768563266876]),
        ("edges", [-(2**63), 2**63 - 1]),
    ],
    DataType.UINT8ARRAY: [("edges", [0, 23, 127, 128, 250, 255])],
    DataType.UINT16ARRAY: [("spec", [30, 52360]), ("edges", [0, 65535])],
    DataType.UINT32ARRAY: [("spec", [52, 3293969225]), ("edges", [0, 2**32 - 1])],
    DataType.UINT64ARRAY: [("spec", [52, 16444743074749521625]), ("edges", [0, 2**64 - 1])],
    DataType.FLOATARRAY: [
        ("values", [3.140000104904175, -0.0, 1.5, math.nan, math.inf, -math.inf]),
        ("empty", []),
    ],
    DataType.DOUBLEARRAY: [("values", [math.pi, -0.0, 1e308, math.nan, math.inf, -math.inf])],
    DataType.BOOLEANARRAY: [
        # 12 values: the last byte is padded (the spec's example).
        ("spec", [False, False, True, True, False, True, False, False, True, True, False, True]),
        ("byte", [True, False, False, False, False, False, False, True]),
        ("empty", []),
    ],
    DataType.STRINGARRAY: [
        ("spec", ["ABC", "hello"]),
        ("utf8", ["Grüße ✓", "", "x"]),
        ("empty", []),
    ],
    DataType.DATETIMEARRAY: [("spec", [1256102875335, 1656107875000]), ("t", [0, T])],
}


def valid_cases() -> dict[str, Payload]:
    cases: dict[str, Payload] = {}
    for datatype, values in _SCALARS.items():
        for label, value in values:
            metric = Metric(name="m", alias=1, datatype=datatype, value=value, timestamp=T)  # type: ignore[arg-type]
            cases[f"scalar_{datatype.name.lower()}_{label}"] = Payload(
                timestamp=T, seq=1, metrics=[metric]
            )
    for datatype, arrays in _ARRAYS.items():
        for label, items in arrays:
            metric = Metric(name="m", alias=1, datatype=datatype, value=items, timestamp=T)  # type: ignore[arg-type]
            element = datatype.name.lower().removesuffix("array")
            cases[f"array_{element}_{label}"] = Payload(timestamp=T, seq=1, metrics=[metric])
    cases["null_metric"] = Payload(
        timestamp=T,
        seq=2,
        metrics=[Metric(name="m", datatype=DataType.DOUBLE, is_null=True, timestamp=T)],
    )
    cases["nbirth"] = Payload(
        timestamp=T,
        seq=0,
        metrics=[
            Metric(name="bdSeq", datatype=DataType.INT64, value=3, timestamp=T),
            Metric(
                name="Node Control/Rebirth", datatype=DataType.BOOLEAN, value=False, timestamp=T
            ),
            Metric(name="Temperature", alias=1, datatype=DataType.FLOAT, value=21.5, timestamp=T),
            Metric(name="Unknown", alias=2, datatype=DataType.INT32, is_null=True, timestamp=T),
            Metric(
                name="Setpoint",
                alias=3,
                datatype=DataType.DOUBLE,
                value=20.0,
                timestamp=T,
                properties={"engUnit": "degC", "readOnly": False},
            ),
        ],
    )
    cases["ndata_alias_only"] = Payload(
        timestamp=T + 1000,
        seq=1,
        metrics=[Metric(alias=1, datatype=DataType.FLOAT, value=22.0, timestamp=T + 1000)],
    )
    cases["ddata_name_only_historical"] = Payload(
        timestamp=T + 2000,
        seq=2,
        metrics=[
            Metric(
                name="Temperature",
                datatype=DataType.FLOAT,
                value=19.0,
                timestamp=T - 60_000,
                is_historical=True,
            )
        ],
    )
    cases["ndeath"] = Payload(
        timestamp=T, metrics=[Metric(name="bdSeq", datatype=DataType.INT64, value=3)]
    )
    cases["ddeath"] = Payload(timestamp=T, seq=7)
    cases["ncmd_rebirth"] = Payload(
        timestamp=T,
        metrics=[
            Metric(name="Node Control/Rebirth", datatype=DataType.BOOLEAN, value=True, timestamp=T)
        ],
    )
    cases["ddata_command_response"] = Payload(
        timestamp=T,
        seq=2,
        metrics=[
            Metric(
                name="response",
                datatype=DataType.STRING,
                timestamp=T,
                value='{"metric":"Setpoint","status":"ack","value":"42","ts":1700000000000,"detail":""}',
            )
        ],
    )
    # A writable device's birth with a String response metric, whose birth value is "".
    cases["dbirth_command_response"] = Payload(
        timestamp=T,
        seq=1,
        metrics=[
            Metric(name="Setpoint", alias=1, datatype=DataType.INT32, value=0, timestamp=T),
            Metric(name="response", alias=2, datatype=DataType.STRING, value="", timestamp=T),
        ],
    )
    cases["ddata_command_id"] = Payload(
        timestamp=T,
        seq=3,
        metrics=[
            Metric(
                name="Setpoint",
                datatype=DataType.INT32,
                value=42,
                timestamp=T,
                properties={"requestId": "write-1"},
            )
        ],
    )
    # Property values of every basic type, plain and typed, and a typed null. Keys are
    # sorted so a decoder that keeps them in a map re-encodes the same bytes.
    cases["properties_types"] = Payload(
        timestamp=T,
        seq=0,
        metrics=[
            Metric(
                name="m",
                datatype=DataType.INT32,
                value=1,
                timestamp=T,
                properties={
                    "Quality": Typed(DataType.INT32, 192),
                    "bool": True,
                    "datetime": Typed(DataType.DATETIME, T),
                    "double": -0.5,
                    "engUnit": "degC",
                    "float": Typed(DataType.FLOAT, 1.5),
                    "int16": Typed(DataType.INT16, -32768),
                    "int64": -(2**63),
                    "int8": Typed(DataType.INT8, -1),
                    "null": Typed(DataType.STRING, None),
                    "text": Typed(DataType.TEXT, "a\nb"),
                    "uint16": Typed(DataType.UINT16, 65535),
                    "uint32": Typed(DataType.UINT32, 2**32 - 1),
                    "uint64": Typed(DataType.UINT64, 2**64 - 1),
                    "uint8": Typed(DataType.UINT8, 255),
                },
            )
        ],
    )
    # UUID on its own: Tahu Java has no UUID property type (docs/tahu.md F13).
    cases["properties_uuid"] = Payload(
        timestamp=T,
        seq=0,
        metrics=[
            Metric(
                name="m",
                datatype=DataType.INT32,
                value=1,
                timestamp=T,
                properties={"uuid": Typed(DataType.UUID, "123e4567-e89b-12d3-a456-426614174000")},
            )
        ],
    )
    # Nested PropertySets and a PropertySetList (Sparkplug 3.0, 6.4.16), empty ones too.
    cases["properties_sets"] = Payload(
        timestamp=T,
        seq=0,
        metrics=[
            Metric(
                name="m",
                datatype=DataType.INT32,
                value=1,
                timestamp=T,
                properties={
                    "empty": {},
                    "list": [
                        {"low": 0, "unit": "V"},
                        {},
                        {"deep": {"Quality": Typed(DataType.INT32, 0)}},
                    ],
                    "none": [],
                    "range": {"high": 10.0, "low": Typed(DataType.INT32, -10)},
                },
            )
        ],
    )
    return cases


def invalid_cases() -> dict[str, tuple[bytes, str]]:
    truncated = encode(valid_cases()["nbirth"])[:-3]
    no_type = pb.Payload()
    metric = no_type.metrics.add()
    metric.name = "m"
    metric.int_value = 1
    wrong_field = pb.Payload()
    metric = wrong_field.metrics.add()
    metric.name = "m"
    metric.datatype = DataType.BOOLEAN
    metric.string_value = "true"
    no_value = pb.Payload()
    metric = no_value.metrics.add()
    metric.name = "m"
    metric.datatype = DataType.INT32
    null_with_value = pb.Payload()
    metric = null_with_value.metrics.add()
    metric.name = "m"
    metric.datatype = DataType.INT32
    metric.is_null = True
    metric.int_value = 5

    def properties(*values: pb.Payload.PropertyValue, keys: tuple[str, ...] = ("a",)) -> bytes:
        message = pb.Payload()
        metric = message.metrics.add(name="m", datatype=DataType.INT32, int_value=1)
        metric.properties.keys.extend(keys)
        metric.properties.values.extend(values)
        return message.SerializeToString()

    prop = pb.Payload.PropertyValue
    nested_lengths = prop(type=20)
    nested_lengths.propertyset_value.keys.extend(["x", "y"])
    nested_lengths.propertyset_value.values.add(type=DataType.INT32, int_value=1)

    def array(datatype: DataType, data: bytes) -> bytes:
        message = pb.Payload()
        message.metrics.add(name="m", datatype=datatype, bytes_value=data)
        return message.SerializeToString()

    array_int_value = pb.Payload()
    array_int_value.metrics.add(name="m", datatype=DataType.INT32ARRAY, int_value=1)
    return {
        "array_partial_value": (
            array(DataType.INT32ARRAY, b"\x01\x00\x00\x00\x02"),
            "Int32Array bytes are not a whole number of 4-byte values",
        ),
        "array_value_field_mismatch": (
            array_int_value.SerializeToString(),
            "Int32Array metric carries int_value, not bytes_value",
        ),
        "booleanarray_no_count": (
            array(DataType.BOOLEANARRAY, b"\x01\x00"),
            "BooleanArray shorter than its 4-byte count",
        ),
        "booleanarray_short": (
            array(DataType.BOOLEANARRAY, (12).to_bytes(4, "little") + b"\x34"),
            "BooleanArray of 12 values with 1 byte of bits, needs 2",
        ),
        "booleanarray_long": (
            array(DataType.BOOLEANARRAY, (8).to_bytes(4, "little") + b"\x81\x00"),
            "BooleanArray of 8 values with 2 bytes of bits, needs 1",
        ),
        "stringarray_no_nul": (
            array(DataType.STRINGARRAY, b"ABC\x00hello"),
            "StringArray whose last string has no NUL",
        ),
        "stringarray_not_utf8": (
            array(DataType.STRINGARRAY, b"\xff\x00"),
            "StringArray string is not UTF-8",
        ),
        "null_with_value": (
            null_with_value.SerializeToString(),
            "metric has is_null and a value (birth values rule)",
        ),
        "property_value_field_mismatch": (
            properties(prop(type=DataType.STRING, int_value=1)),
            "String property carries int_value",
        ),
        "property_null_with_value": (
            properties(prop(type=DataType.INT32, is_null=True, int_value=1)),
            "property has is_null and a value",
        ),
        "property_value_missing": (
            properties(prop(type=DataType.INT32)),
            "property is neither null nor valued",
        ),
        "property_set_field_mismatch": (
            properties(prop(type=20, string_value="x")),
            "PropertySet property carries string_value",
        ),
        "property_set_list_field_mismatch": (
            properties(prop(type=21, propertyset_value=pb.Payload.PropertySet())),
            "PropertySetList property carries propertyset_value",
        ),
        "property_key_twice": (
            properties(
                prop(type=DataType.INT32, int_value=1),
                prop(type=DataType.INT32, int_value=2),
                keys=("a", "a"),
            ),
            "PropertySet holds the key 'a' twice",
        ),
        "property_nested_lengths": (
            properties(nested_lengths),
            "nested PropertySet keys and values differ in length",
        ),
        "truncated": (truncated, "protobuf message ends mid-field"),
        "datatype_missing": (
            no_type.SerializeToString(),
            "metric has a value but no datatype or alias",
        ),
        "value_field_mismatch": (
            wrong_field.SerializeToString(),
            "Boolean metric carries string_value",
        ),
        "value_missing": (no_value.SerializeToString(), "metric is neither null nor valued"),
        "garbage": (b"\xff\xff\xff\xff", "not a protobuf message"),
    }


def structured_cases() -> dict[str, bytes]:
    """Build the wire example directly, independently of the codec."""
    birth = pb.Payload(timestamp=T, seq=0)
    birth.metrics.add(name="bdSeq", datatype=DataType.INT64, long_value=3, timestamp=T)
    birth.metrics.add(
        name="Node Control/Rebirth", datatype=DataType.BOOLEAN, boolean_value=False, timestamp=T
    )
    birth.metrics.add(
        name="Temperature", alias=1, datatype=DataType.INT32, int_value=21, timestamp=T
    )
    table = birth.metrics.add(name="Table", alias=2, datatype=DataType.DATASET, timestamp=T)
    table.dataset_value.num_of_columns = 1
    table.dataset_value.columns.append("c")
    table.dataset_value.types.append(DataType.INT32)
    table.dataset_value.rows.add().elements.add(int_value=7)
    definition = birth.metrics.add(
        name="_types_/MotorType", alias=5, datatype=DataType.TEMPLATE, timestamp=T
    )
    definition.template_value.is_definition = True
    definition.template_value.metrics.add(
        name="rpm", datatype=DataType.INT32, int_value=0, timestamp=T
    )
    motor = birth.metrics.add(name="Motor", alias=3, datatype=DataType.TEMPLATE, timestamp=T)
    motor.template_value.is_definition = False
    motor.template_value.template_ref = "MotorType"
    motor.template_value.metrics.add(
        name="rpm", datatype=DataType.INT32, int_value=1500, timestamp=T
    )
    birth.metrics.add(
        name="Config", alias=4, datatype=DataType.FILE, bytes_value=b"\x01", timestamp=T
    ).metadata.file_name = "config.bin"
    birth.metrics.add(name="Empty", alias=6, datatype=DataType.DATASET, is_null=True, timestamp=T)
    return {"nbirth": birth.SerializeToString()}


def command_cases() -> dict[str, tuple[Payload, bool]]:
    """name -> (write command, datatypes on the wire).

    Sparkplug asks commands to leave datatypes out, so a decoder takes them from the birth
    (by alias, or by name for a node without aliases): `COMMAND_TYPES` stands in for it.
    The `_with_datatype` forms keep it, as Tahu's Edge Node needs it to decode a command
    and the TCK checks it; they are the forms a Host sends, by alias when the birth
    declared one and by name otherwise, and cover each value field.
    """
    return {
        "dcmd_alias": (
            Payload(
                timestamp=T,
                metrics=[Metric(alias=3, datatype=DataType.DOUBLE, value=21.5, timestamp=T)],
            ),
            False,
        ),
        "dcmd_two_aliases": (
            Payload(
                timestamp=T,
                metrics=[
                    Metric(alias=1, datatype=DataType.FLOAT, value=22.5, timestamp=T),
                    Metric(alias=4, datatype=DataType.UINT64, value=2**64 - 1, timestamp=T),
                ],
            ),
            False,
        ),
        "ncmd_name": (
            Payload(
                timestamp=T,
                metrics=[Metric(name="Counter", datatype=DataType.UINT64, value=7, timestamp=T)],
            ),
            False,
        ),
        "ncmd_name_with_datatype": (
            Payload(
                timestamp=T,
                metrics=[
                    Metric(name="Setpoint", datatype=DataType.DOUBLE, value=20.5, timestamp=T)
                ],
            ),
            True,
        ),
        "ncmd_alias_with_datatype": (
            Payload(
                timestamp=T,
                metrics=[Metric(alias=5, datatype=DataType.BOOLEAN, value=True, timestamp=T)],
            ),
            True,
        ),
        "dcmd_alias_with_datatype": (
            Payload(
                timestamp=T,
                metrics=[Metric(alias=4, datatype=DataType.UINT64, value=2**64 - 1, timestamp=T)],
            ),
            True,
        ),
        "dcmd_alias_int32_with_datatype": (
            Payload(
                timestamp=T,
                metrics=[Metric(alias=6, datatype=DataType.INT32, value=-5, timestamp=T)],
            ),
            True,
        ),
        "dcmd_id_with_datatype": (
            Payload(
                timestamp=T,
                metrics=[
                    Metric(
                        alias=6,
                        datatype=DataType.INT32,
                        value=42,
                        timestamp=T,
                        properties={"requestId": "write-1"},
                    )
                ],
            ),
            True,
        ),
        "dcmd_alias_array": (
            Payload(
                timestamp=T,
                metrics=[Metric(alias=7, datatype=DataType.INT16ARRAY, value=[-1, 2], timestamp=T)],
            ),
            False,
        ),
        "dcmd_name_with_datatype": (
            Payload(
                timestamp=T,
                metrics=[Metric(name="Mode", datatype=DataType.STRING, value="auto", timestamp=T)],
            ),
            True,
        ),
    }


#: The birth types the command cases refer to, by alias and by name.
COMMAND_TYPES: dict[int | str, DataType] = {
    1: DataType.FLOAT,
    3: DataType.DOUBLE,
    4: DataType.UINT64,
    5: DataType.BOOLEAN,
    6: DataType.INT32,
    7: DataType.INT16ARRAY,
    "Temperature": DataType.FLOAT,
    "Setpoint": DataType.DOUBLE,
    "Counter": DataType.UINT64,
    "Mode": DataType.STRING,
}


def write_commands(directory: Path) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for name, (payload, on_wire) in command_cases().items():
        data = encode(payload, strip_datatypes=not on_wire)
        decoded = payload_to_json(decode(data, COMMAND_TYPES))
        (directory / f"{name}.bin").write_bytes(data)
        text = json.dumps(decoded, indent=2, ensure_ascii=False) + "\n"
        (directory / f"{name}.json").write_text(text, encoding="utf-8")
        written += [directory / f"{name}.bin", directory / f"{name}.json"]
    types = {
        "aliases": {str(k): t.name for k, t in COMMAND_TYPES.items() if isinstance(k, int)},
        "names": {k: t.name for k, t in COMMAND_TYPES.items() if isinstance(k, str)},
    }
    path = directory / "datatypes.json"
    path.write_text(json.dumps(types, indent=2) + "\n", encoding="utf-8")
    return [*written, path]


def write(directory: Path) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for name, payload in valid_cases().items():
        (directory / f"{name}.bin").write_bytes(encode(payload))
        text = json.dumps(payload_to_json(payload), indent=2, ensure_ascii=False) + "\n"
        (directory / f"{name}.json").write_text(text, encoding="utf-8")
        written += [directory / f"{name}.bin", directory / f"{name}.json"]
    for name, data in structured_cases().items():
        (directory / "structured").mkdir(exist_ok=True)
        text = json.dumps(payload_to_json(decode(data)), indent=2, ensure_ascii=False) + "\n"
        (directory / "structured" / f"{name}.bin").write_bytes(data)
        (directory / "structured" / f"{name}.json").write_text(text, encoding="utf-8")
        written += [
            directory / "structured" / f"{name}.bin",
            directory / "structured" / f"{name}.json",
        ]
    reasons: dict[str, str] = {}
    for name, (data, reason) in invalid_cases().items():
        (directory / f"invalid_{name}.bin").write_bytes(data)
        reasons[f"invalid_{name}.bin"] = reason
        written.append(directory / f"invalid_{name}.bin")
    (directory / "invalid.json").write_text(json.dumps(reasons, indent=2) + "\n", encoding="utf-8")
    written.append(directory / "invalid.json")
    written += write_limits(directory / "limits")
    written += write_commands(directory / "commands")
    return written


# -- decode limits ------------------------------------------------------------------

#: The limits the cases in `golden/limits/` sit at and just over. Any set works the same
#: way; these are round sizes for a small device.
GOLDEN_LIMITS = DecodeLimits(
    frame=256 * 1024, metrics=256, properties=32, depth=8, value_bytes=16 * 1024, name_bytes=256
)


def _limit_payload(
    *,
    metrics: int = 1,
    name: str = "m",
    value: str | None = None,
    blob: bytes | None = None,
    blob_type: DataType = DataType.BYTES,
    properties: int = 0,
    depth: int = 0,
    key: str = "k",
    body: bytes | None = None,
) -> bytes:
    """A payload built with the raw protobuf so the edges are exact."""
    message = pb.Payload(timestamp=T, seq=1)
    if body is not None:
        message.body = body
    for index in range(metrics):
        metric = message.metrics.add(timestamp=T)
        metric.name = name if metrics == 1 else f"m{index}"
        if value is not None:
            metric.datatype = DataType.STRING
            metric.string_value = value
        elif blob is not None:
            metric.datatype = blob_type
            metric.bytes_value = blob
        else:
            metric.datatype = DataType.INT32
            metric.int_value = index
        if index == 0 and (properties or depth):
            target = metric.properties
            for level in range(1, depth):
                target.keys.append(f"level{level}")
                child = target.values.add(type=20)  # PropertySet
                target = child.propertyset_value
            for item in range(max(properties, 1)):
                target.keys.append(key if item == 0 else f"{key}{item}")
                target.values.add(type=DataType.INT32, int_value=item)
    return message.SerializeToString()


def _frame(size: int, limits: DecodeLimits) -> bytes:
    """A payload of exactly `size` bytes from String metrics within the value limit."""
    message = pb.Payload(timestamp=T, seq=1)
    while len(message.SerializeToString()) < size:
        metric = message.metrics.add(name=f"m{len(message.metrics)}", timestamp=T)
        metric.datatype = DataType.STRING
        metric.string_value = "x" * limits.value_bytes
    # Shrink the last value until the frame is exact (its length prefix may shrink too).
    last = message.metrics[-1]
    while (excess := len(message.SerializeToString()) - size) > 0:
        last.string_value = last.string_value[: len(last.string_value) - excess]
    while (missing := size - len(message.SerializeToString())) > 0:
        last.string_value += "x" * missing
    data = message.SerializeToString()
    assert len(data) == size
    assert len(message.metrics) <= limits.metrics
    return data


def limit_cases(limits: DecodeLimits = GOLDEN_LIMITS) -> dict[str, tuple[bytes, bool, str]]:
    """name -> (payload, accepted under `limits`, what it tests).

    Each rejected case is over exactly one limit and within all the others."""
    over = "x" * (limits.value_bytes + 1)
    at = "x" * limits.value_bytes
    frame_at = _frame(limits.frame, limits)
    frame_over = _frame(limits.frame + 1, limits)
    return {
        "frame_at": (frame_at, True, "payload exactly at the frame limit"),
        "frame_over": (frame_over, False, "payload one byte over the frame limit"),
        "metrics_at": (_limit_payload(metrics=limits.metrics), True, "metric count at limit"),
        "metrics_over": (_limit_payload(metrics=limits.metrics + 1), False, "one metric too many"),
        "properties_at": (_limit_payload(properties=limits.properties), True, "property count"),
        "properties_over": (_limit_payload(properties=limits.properties + 1), False, "properties"),
        "depth_at": (_limit_payload(depth=limits.depth), True, "PropertySet nesting at limit"),
        "depth_over": (_limit_payload(depth=limits.depth + 1), False, "nesting one too deep"),
        "string_at": (_limit_payload(value=at), True, "string value at the byte limit"),
        "string_over": (_limit_payload(value=over), False, "string value one byte over"),
        "string_utf8_over": (
            _limit_payload(value="é" * (limits.value_bytes // 2) + "x"),
            False,
            "UTF-8 string within the character count but over the byte limit",
        ),
        "bytes_at": (_limit_payload(blob=b"\x01" * limits.value_bytes), True, "bytes at limit"),
        "bytes_over": (_limit_payload(blob=b"\x01" * (limits.value_bytes + 1)), False, "bytes"),
        "array_at": (
            _limit_payload(blob=b"\x01" * limits.value_bytes, blob_type=DataType.UINT8ARRAY),
            True,
            "UInt8Array at the byte limit",
        ),
        "array_over": (
            _limit_payload(blob=b"\x01" * (limits.value_bytes + 1), blob_type=DataType.UINT8ARRAY),
            False,
            "UInt8Array one byte over",
        ),
        "body_over": (_limit_payload(body=b"\x01" * (limits.value_bytes + 1)), False, "body"),
        "name_at": (_limit_payload(name="n" * limits.name_bytes), True, "metric name at limit"),
        "name_over": (_limit_payload(name="n" * (limits.name_bytes + 1)), False, "metric name"),
        "key_over": (
            _limit_payload(properties=1, key="k" * (limits.name_bytes + 1)),
            False,
            "property key over the name limit",
        ),
    }


def write_limits(directory: Path) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    manifest: dict[str, dict[str, object]] = {}
    written: list[Path] = []
    for name, (data, accepted, reason) in limit_cases().items():
        path = directory / f"{name}.bin"
        path.write_bytes(data)
        manifest[path.name] = {"accepted": accepted, "reason": reason}
        written.append(path)
    limits = {k: getattr(GOLDEN_LIMITS, k) for k in GOLDEN_LIMITS.__dataclass_fields__}
    document = {"limits": limits, "cases": manifest}
    (directory / "limits.json").write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    toml = "".join(f"{key} = {value}\n" for key, value in limits.items())
    (directory / "limits.toml").write_text(toml, encoding="utf-8")
    return [*written, directory / "limits.json", directory / "limits.toml"]
