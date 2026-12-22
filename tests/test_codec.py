import math
import re
from pathlib import Path

import pytest

from spbcheck.codec import (
    CodecError,
    DataType,
    Metric,
    Payload,
    Typed,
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
    structured_cases,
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


def test_structured_values_round_trip() -> None:
    raw = structured_cases()["nbirth"]
    payload = decode(raw, limits=GOLDEN_LIMITS)
    assert encode(payload) == raw
    assert payload.metrics[3].value == {"columns": ["c"], "types": ["INT32"], "rows": [[7]]}
    assert payload.metrics[6].metadata == {"file_name": "config.bin"}
    assert payload_from_json(payload_to_json(payload)) == payload
    data = pb.Payload()
    data.metrics.add(alias=5, bytes_value=b"\x01\x00\x00\x00")
    decoded = decode(data.SerializeToString(), {5: DataType.FILE})
    assert decoded.metrics[0].value == b"\x01\x00\x00\x00"


@pytest.mark.parametrize(
    "fault", ["width", "count", "type", "definition", "ref", "property", "properties"]
)
def test_invalid_structures(fault: str) -> None:
    birth = pb.Payload.FromString(structured_cases()["nbirth"])
    table = birth.metrics[3].dataset_value
    instance = birth.metrics[5].template_value
    if fault == "width":
        table.rows.add()
    elif fault == "count":
        table.num_of_columns = 2
    elif fault == "type":
        table.types[0] = 16
    elif fault == "definition":
        instance.ClearField("is_definition")
    elif fault == "ref":
        instance.ClearField("template_ref")
    else:
        birth.metrics[2].datatype = 20 if fault == "property" else 21
    with pytest.raises(CodecError):
        decode(birth.SerializeToString())


def _array_bytes(datatype: DataType, value: object) -> bytes:
    message = pb.Payload()
    message.ParseFromString(encode(Payload(metrics=[Metric("m", datatype=datatype, value=value)])))  # type: ignore[arg-type]
    return message.metrics[0].bytes_value


@pytest.mark.parametrize(
    ("datatype", "value", "raw"),
    [
        # The examples of Sparkplug 3.0, 6.4.16, corrected where they contradict its text.
        (DataType.INT8ARRAY, [-23, 123], b"\xe9\x7b"),
        (
            DataType.INT32ARRAY,
            [123456789, 987654321],
            bytes.fromhex("15cd5b07b168de3a"),
        ),
        (DataType.UINT16ARRAY, [30, 52360], b"\x1e\x00\x88\xcc"),
        (DataType.FLOATARRAY, [1.5, -2.0], bytes.fromhex("0000c03f000000c0")),
        (DataType.DOUBLEARRAY, [1.0], bytes.fromhex("000000000000f03f")),
        (
            DataType.BOOLEANARRAY,
            [False, False, True, True, False, True, False, False, True],
            b"\x09\x00\x00\x00\x34\x80",
        ),
        (DataType.STRINGARRAY, ["ABC", "hello"], b"ABC\x00hello\x00"),
        (DataType.STRINGARRAY, [""], b"\x00"),
        (DataType.DATETIMEARRAY, [1256102875335], (1256102875335).to_bytes(8, "little")),
        (DataType.UINT64ARRAY, [], b""),
    ],
)
def test_arrays_pack_little_endian_in_bytes_value(
    datatype: DataType, value: object, raw: bytes
) -> None:
    assert _array_bytes(datatype, value) == raw
    message = pb.Payload()
    message.metrics.add(name="m", datatype=datatype, bytes_value=raw)
    assert decode(message.SerializeToString()).metrics[0].value == value


def test_boolean_array_padding_bits_are_ignored() -> None:
    message = pb.Payload()
    message.metrics.add(
        name="m", datatype=DataType.BOOLEANARRAY, bytes_value=b"\x0c\x00\x00\x00\x34\xdf"
    )
    assert decode(message.SerializeToString()).metrics[0].value == [
        False,
        False,
        True,
        True,
        False,
        True,
        False,
        False,
        True,
        True,
        False,
        True,
    ]


@pytest.mark.parametrize(
    ("datatype", "value", "message"),
    [
        (DataType.INT8ARRAY, 1, "needs a list"),
        (DataType.INT8ARRAY, [128], "outside INT8"),
        (DataType.UINT32ARRAY, [-1], "outside UINT32"),
        (DataType.INT16ARRAY, [True], "needs an int"),
        (DataType.FLOATARRAY, [3.5e38], "FLOATARRAY"),
        (DataType.DOUBLEARRAY, [10**400], "DOUBLEARRAY"),
        (DataType.DOUBLEARRAY, ["1"], "needs numbers"),
        (DataType.DOUBLEARRAY, [False], "needs numbers"),
        (DataType.BOOLEANARRAY, [1], "needs bools"),
        (DataType.STRINGARRAY, [1], "needs strs"),
        (DataType.STRINGARRAY, ["a\x00b"], "NUL"),
        (DataType.DATETIMEARRAY, [-1], "outside DATETIME"),
    ],
)
def test_array_values_must_fit_their_element_type(
    datatype: DataType, value: object, message: str
) -> None:
    with pytest.raises(CodecError, match=message):
        _array_bytes(datatype, value)


@pytest.mark.parametrize(
    ("text", "error"),
    [([[1]], "an array holds"), ([None], "an array holds"), ([{"base64": ""}], "an array holds")],
)
def test_array_json_holds_only_plain_values(text: object, error: str) -> None:
    from spbcheck.codec import value_from_json

    with pytest.raises(CodecError, match=error):
        value_from_json(text)
    assert value_from_json([1, {"float": "-inf"}]) == [1, -math.inf]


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


def test_typed_and_nested_properties_round_trip() -> None:
    properties: dict[str, object] = {
        "Quality": Typed(DataType.INT32, 500),
        "null": Typed(DataType.DOUBLE, None),
        "set": {"low": Typed(DataType.UINT8, 7), "inner": {}},
        "sets": [{"a": "x"}, {}],
    }
    payload = Payload(
        metrics=[Metric("m", datatype=DataType.INT32, value=1, properties=properties)]
    )
    decoded = decode(encode(payload)).metrics[0]
    assert decoded.properties == properties
    assert (
        payload_from_json(payload_to_json(decode(encode(payload)))).metrics[0].properties
        == properties
    )
    assert decoded.property_wire == [
        ("Quality", DataType.INT32, "int_value"),
        ("null", DataType.DOUBLE, "is_null"),
        ("set", 20, "propertyset_value"),
        ("set/low", DataType.UINT8, "int_value"),
        ("set/inner", 20, "propertyset_value"),
        ("sets", 21, "propertysets_value"),
        ("sets[0]/a", DataType.STRING, "string_value"),
    ]


def test_a_typed_property_of_its_plain_type_decodes_plain() -> None:
    payload = Payload(
        metrics=[
            Metric(
                "m", datatype=DataType.INT32, value=1, properties={"s": Typed(DataType.STRING, "x")}
            )
        ]
    )
    assert decode(encode(payload)).metrics[0].properties == {"s": "x"}


@pytest.mark.parametrize(
    "value",
    [
        Typed(DataType.BYTES, b"x"),
        Typed(20, {"a": 1}),
        Typed(99, None),
        Typed(DataType.INT8, 300),
        [{"a": 1}, "x"],
        None,
        b"x",
    ],
)
def test_unencodable_properties_are_refused(value: object) -> None:
    payload = Payload(
        metrics=[Metric("m", datatype=DataType.INT32, value=1, properties={"p": value})]
    )
    with pytest.raises(CodecError):
        encode(payload)


def test_a_property_without_a_valid_type_keeps_what_was_sent() -> None:
    message = pb.Payload()
    metric = message.metrics.add(name="m", datatype=DataType.INT32, int_value=1)
    metric.properties.keys.extend(["none", "bad", "set"])
    metric.properties.values.add(int_value=5)
    metric.properties.values.add(type=DataType.BYTES, string_value="x")
    metric.properties.values.add().propertyset_value.keys.append("k")
    metric.properties.values[2].propertyset_value.values.add(
        type=DataType.BOOLEAN, boolean_value=True
    )
    decoded = decode(message.SerializeToString()).metrics[0]
    assert decoded.properties == {"none": 5, "bad": "x", "set": {"k": True}}
    assert [entry[1] for entry in decoded.property_wire] == [
        None,
        DataType.BYTES,
        None,
        DataType.BOOLEAN,
    ]


@pytest.mark.parametrize(
    "form",
    [{"type": "BYTES", "value": "x"}, {"sets": [1]}, {"set": [1]}, {"other": 1}, [1, 2]],
)
def test_bad_property_json_is_refused(form: object) -> None:
    with pytest.raises(CodecError):
        payload_from_json(
            {"metrics": [{"name": "m", "datatype": "INT32", "value": 1, "properties": {"p": form}}]}
        )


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
        "array_over": "value_bytes",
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
