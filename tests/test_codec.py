import math
import re
from pathlib import Path

import pytest

from spbcheck.codec import (
    CodecError,
    DataType,
    Metric,
    Payload,
    decode,
    encode,
    load_limits,
    payload_from_json,
    payload_to_json,
)
from spbcheck.golden import (
    COMMAND_TYPES,
    GOLDEN_LIMITS,
    command_cases,
    invalid_cases,
    limit_cases,
    unsupported_cases,
    valid_cases,
)
from spbcheck.proto import sparkplug_b_pb2 as pb


@pytest.mark.parametrize("name", sorted(valid_cases()))
def test_golden_cases_round_trip(name: str) -> None:
    payload = valid_cases()[name]
    decoded = decode(encode(payload))
    assert payload_to_json(decoded) == payload_to_json(payload)
    assert payload_to_json(payload_from_json(payload_to_json(payload))) == payload_to_json(payload)


@pytest.mark.parametrize("name", sorted(invalid_cases()))
def test_invalid_cases_are_rejected(name: str) -> None:
    with pytest.raises(CodecError):
        decode(invalid_cases()[name][0])


@pytest.mark.parametrize("name", sorted(command_cases()))
def test_write_commands_need_the_birth_types_unless_named_with_a_datatype(name: str) -> None:
    payload, on_wire = command_cases()[name]
    data = encode(payload, strip_datatypes=not on_wire)
    assert payload_to_json(decode(data, COMMAND_TYPES)) == payload_to_json(payload)
    assert all(m.datatype_on_wire is on_wire for m in decode(data, COMMAND_TYPES).metrics)
    if not on_wire:
        with pytest.raises(CodecError, match="no known datatype"):
            decode(data)


def test_unsupported_datatypes_keep_the_metric_without_its_value() -> None:
    payload = decode(unsupported_cases()["nbirth"])
    kept = {m.name: (m.datatype, m.unsupported, m.value) for m in payload.metrics}
    assert kept["Temperature"] == (DataType.INT32, False, 21)
    for name, datatype in [
        ("Table", DataType.DATASET),
        ("Motor", DataType.TEMPLATE),
        ("Config", DataType.FILE),
        ("Samples", DataType.INT32ARRAY),
    ]:
        assert kept[name] == (datatype, True, None), name
    assert kept["Empty"] == (DataType.DATASET, False, None)  # a null DataSet is just null
    assert payload_from_json(payload_to_json(payload)) == payload
    # DATA without datatypes: the birth's type says the value is not read.
    data = pb.Payload()
    data.metrics.add(alias=5, bytes_value=b"\x01\x00\x00\x00")
    decoded = decode(data.SerializeToString(), {5: DataType.INT32ARRAY})
    assert decoded.metrics[0].unsupported
    with pytest.raises(CodecError, match="no value to encode"):
        encode(payload)


@pytest.mark.parametrize(
    ("datatype", "value", "field", "raw"),
    [
        (DataType.INT8, -1, "int_value", 0xFFFFFFFF),
        (DataType.INT32, -(2**31), "int_value", 2**31),
        (DataType.INT64, -1, "long_value", 2**64 - 1),
        (DataType.UINT32, 2**32 - 1, "int_value", 2**32 - 1),
        (DataType.UINT64, 2**64 - 1, "long_value", 2**64 - 1),
    ],
)
def test_integers_use_twos_complement_in_spec_fields(
    datatype: DataType, value: int, field: str, raw: int
) -> None:
    message = pb.Payload()
    message.ParseFromString(encode(Payload(metrics=[Metric("m", datatype=datatype, value=value)])))
    assert message.metrics[0].WhichOneof("value") == field
    assert getattr(message.metrics[0], field) == raw


def test_uint32_in_long_value_is_accepted_like_tahu_c() -> None:
    message = pb.Payload()
    metric = message.metrics.add()
    metric.name, metric.datatype, metric.long_value = "m", DataType.UINT32, 7
    assert decode(message.SerializeToString()).metrics[0].value == 7


@pytest.mark.parametrize(
    ("datatype", "value"),
    [
        (DataType.INT8, 128),
        (DataType.UINT8, -1),
        (DataType.UINT64, 2**64),
        (DataType.INT32, True),
        (DataType.BOOLEAN, 1),
        (DataType.STRING, b"x"),
        (DataType.BYTES, "x"),
        (DataType.FLOAT, "1"),
        (DataType.DATASET, 1),
    ],
)
def test_encode_rejects_values_outside_the_type(datatype: DataType, value: object) -> None:
    with pytest.raises(CodecError):
        encode(Payload(metrics=[Metric("m", datatype=datatype, value=value)]))  # type: ignore[arg-type]


def test_value_without_datatype_is_rejected() -> None:
    with pytest.raises(CodecError):
        encode(Payload(metrics=[Metric("m", value=1)]))


def test_alias_types_resolve_data_metrics() -> None:
    data = encode(Payload(metrics=[Metric(alias=4, datatype=DataType.INT16, value=-2)]))
    message = pb.Payload()
    message.ParseFromString(data)
    message.metrics[0].ClearField("datatype")
    stripped = message.SerializeToString()
    with pytest.raises(CodecError):
        decode(stripped)
    assert decode(stripped, {4: DataType.INT16}).metrics[0].value == -2


def test_nan_and_infinity_survive_json() -> None:
    payload = Payload(
        metrics=[
            Metric("a", datatype=DataType.DOUBLE, value=math.nan),
            Metric("b", datatype=DataType.FLOAT, value=-math.inf),
        ]
    )
    back = payload_from_json(payload_to_json(decode(encode(payload))))
    assert math.isnan(back.metrics[0].value)  # type: ignore[arg-type]
    assert back.metrics[1].value == -math.inf


def test_properties_keep_signed_and_basic_types() -> None:
    payload = Payload(
        metrics=[
            Metric(
                "m",
                datatype=DataType.INT32,
                value=1,
                properties={"engUnit": "V", "low": -5, "ratio": 0.5, "readOnly": True},
            )
        ]
    )
    assert decode(encode(payload)).metrics[0].properties == payload.metrics[0].properties


def test_mismatched_property_lengths_are_rejected() -> None:
    message = pb.Payload()
    metric = message.metrics.add()
    metric.name, metric.datatype, metric.int_value = "m", DataType.INT32, 1
    metric.properties.keys.extend(["a", "b"])
    metric.properties.values.add(type=DataType.INT32, int_value=1)
    with pytest.raises(CodecError):
        decode(message.SerializeToString())


def test_strip_datatypes_and_resolve_by_name_or_alias() -> None:
    payload = Payload(
        metrics=[
            Metric("Temp", datatype=DataType.FLOAT, value=1.5),
            Metric(alias=3, datatype=DataType.INT8, value=-3),
        ]
    )
    data = encode(payload, strip_datatypes=True)
    message = pb.Payload()
    message.ParseFromString(data)
    assert not any(m.HasField("datatype") for m in message.metrics)
    with pytest.raises(CodecError):
        decode(data)
    decoded = decode(data, {"Temp": DataType.FLOAT, 3: DataType.INT8})
    assert [m.value for m in decoded.metrics] == [1.5, -3]


@pytest.mark.parametrize("name", sorted(limit_cases()))
def test_decode_limits(name: str) -> None:
    data, accepted, _reason = limit_cases()[name]
    decode(data)  # every case is a valid Sparkplug payload without limits
    if accepted:
        decode(data, limits=GOLDEN_LIMITS)
    else:
        with pytest.raises(CodecError):
            decode(data, limits=GOLDEN_LIMITS)


def test_each_rejected_limit_case_breaks_one_limit() -> None:
    import dataclasses

    single = {
        "frame_over": "frame",
        "metrics_over": "metrics",
        "properties_over": "properties",
        "depth_over": "depth",
        "string_over": "value_bytes",
        "string_utf8_over": "value_bytes",
        "bytes_over": "value_bytes",
        "body_over": "value_bytes",
        "name_over": "name_bytes",
        "key_over": "name_bytes",
    }
    cases = limit_cases()
    assert set(single) == {n for n, (_, ok, _) in cases.items() if not ok}
    for name, field in single.items():
        relaxed = dataclasses.replace(GOLDEN_LIMITS, **{field: 10**9})
        decode(cases[name][0], limits=relaxed)


def test_large_frame_is_rejected_before_parsing() -> None:
    with pytest.raises(CodecError, match="limit"):
        decode(b"\xff" * (GOLDEN_LIMITS.frame + 1), limits=GOLDEN_LIMITS)


def test_limits_load_from_toml(tmp_path: Path) -> None:
    golden = Path(__file__).parents[1] / "golden/limits/limits.toml"
    assert load_limits(golden) == GOLDEN_LIMITS
    path = tmp_path / "limits.toml"
    for text, message in [
        ("frame = 10\n", "missing metrics"),
        ((golden.read_text() + "speed = 1\n"), "unknown speed"),
        (golden.read_text().replace("depth = 8", "depth = 0"), "depth must be a positive"),
        (golden.read_text().replace("depth = 8", "depth = true"), "depth must be a positive"),
        ("frame = ", "limits.toml"),
    ]:
        path.write_text(text)
        with pytest.raises(ValueError, match=re.escape(message)):
            load_limits(path)
    with pytest.raises(ValueError, match=re.escape("absent.toml")):
        load_limits(tmp_path / "absent.toml")
