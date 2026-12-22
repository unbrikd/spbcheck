import json

import pytest

from spbcheck.codec import DataType, Metric, Payload, encode
from spbcheck.golden import GOLDEN_LIMITS, structured_cases
from spbcheck.proto import sparkplug_b_pb2 as pb
from spbcheck.session import REBIRTH, Message, SessionTracker, Severity, Violation

T = 1_700_000_000_000
G, N = "G", "N"


def nbirth(seq: int = 0, bdseq: int = 0, rebirth: bool = True) -> Message:
    metrics = [Metric("bdSeq", datatype=DataType.INT64, value=bdseq, timestamp=T)]
    if rebirth:
        metrics.append(
            Metric("Node Control/Rebirth", datatype=DataType.BOOLEAN, value=False, timestamp=T)
        )
    metrics.append(Metric("Temp", alias=1, datatype=DataType.FLOAT, value=1.0, timestamp=T))
    return Message(
        f"spBv1.0/{G}/NBIRTH/{N}", encode(Payload(timestamp=T, seq=seq, metrics=metrics))
    )


def dbirth(seq: int, device: str = "D", alias: int = 2) -> Message:
    metric = Metric("Level", alias=alias, datatype=DataType.INT32, value=3, timestamp=T)
    return Message(
        f"spBv1.0/{G}/DBIRTH/{N}/{device}", encode(Payload(timestamp=T, seq=seq, metrics=[metric]))
    )


def ndata(seq: int, alias: int = 1, value: float = 2.0, retain: bool = False) -> Message:
    metric = Metric(alias=alias, datatype=DataType.FLOAT, value=value, timestamp=T)
    return Message(
        f"spBv1.0/{G}/NDATA/{N}",
        encode(Payload(timestamp=T, seq=seq, metrics=[metric])),
        retain=retain,
    )


def ddata(seq: int, device: str = "D") -> Message:
    metric = Metric(alias=2, datatype=DataType.INT32, value=4, timestamp=T)
    return Message(
        f"spBv1.0/{G}/DDATA/{N}/{device}", encode(Payload(timestamp=T, seq=seq, metrics=[metric]))
    )


def ndeath(bdseq: int) -> Message:
    payload = Payload(timestamp=T, metrics=[Metric("bdSeq", datatype=DataType.INT64, value=bdseq)])
    return Message(f"spBv1.0/{G}/NDEATH/{N}", encode(payload), qos=1)


def codes(tracker: SessionTracker, message: Message) -> list[str]:
    """Violation codes, without the SHOULD NOT about datatypes in DATA (tested on its own)."""
    found = [v.code for v in tracker.observe(message).violations]
    return [c for c in found if c != "data-datatype-present"]


def test_clean_session_has_no_violations() -> None:
    tracker = SessionTracker()
    for message in [nbirth(), dbirth(1), ndata(2), ddata(3), ndeath(0)]:
        assert codes(tracker, message) == []
    assert not tracker.node(G, N).online


def test_structures_and_partial_template_updates() -> None:
    tracker = SessionTracker()
    birth = Message(f"spBv1.0/{G}/NBIRTH/{N}", structured_cases()["nbirth"])
    assert codes(tracker, birth) == []
    assert tracker.node(G, N).online
    data = pb.Payload(timestamp=T, seq=1)
    instance = data.metrics.add(alias=3, timestamp=T).template_value
    instance.is_definition = False
    instance.template_ref = "MotorType"
    assert codes(tracker, Message(f"spBv1.0/{G}/NDATA/{N}", data.SerializeToString())) == []
    data.seq = 2
    instance.metrics.add(name="unknown", datatype=3, int_value=1)
    assert codes(tracker, Message(f"spBv1.0/{G}/NDATA/{N}", data.SerializeToString())) == [
        "template-invalid"
    ]


def test_nested_instance_needs_a_known_definition() -> None:
    birth = pb.Payload.FromString(structured_cases()["nbirth"])
    for m in birth.metrics[4:6]:
        nested = m.template_value.metrics.add(
            name="sensor", datatype=DataType.TEMPLATE
        ).template_value
        nested.is_definition = False
        nested.template_ref = "unknown"
    message = Message(f"spBv1.0/{G}/NBIRTH/{N}", birth.SerializeToString())
    assert "template-invalid" in codes(SessionTracker(), message)


def test_seq_wraps_at_256() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    for seq in [*range(1, 256), 0, 1]:
        assert codes(tracker, ndata(seq)) == []


def test_seq_gap_requests_rebirth_once() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    first = tracker.observe(ndata(2))
    assert [v.code for v in first.violations if v.code != "data-datatype-present"] == ["seq-gap"]
    assert first.request_rebirth == (G, N)
    assert tracker.observe(ndata(5)).request_rebirth is None
    tracker.observe(nbirth(bdseq=0))
    assert tracker.observe(ndata(9)).request_rebirth == (G, N)


def test_nbirth_needs_seq_zero_bdseq_and_rebirth_control() -> None:
    tracker = SessionTracker()
    assert "nbirth-seq-nonzero" in codes(tracker, nbirth(seq=4))
    assert "nbirth-rebirth-missing" in codes(tracker, nbirth(rebirth=False))
    no_bdseq = Payload(timestamp=T, seq=0, metrics=[])
    assert "nbirth-bdseq-missing" in codes(
        tracker, Message(f"spBv1.0/{G}/NBIRTH/{N}", encode(no_bdseq))
    )


def test_stale_ndeath_is_ignored() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth(bdseq=5))
    observation = tracker.observe(ndeath(4))
    assert [(v.code, v.severity) for v in observation.violations] == [
        ("ndeath-stale", Severity.WARNING)
    ]
    assert tracker.node(G, N).online


def test_data_before_birth_requests_rebirth() -> None:
    tracker = SessionTracker()
    observation = tracker.observe(ndata(1))
    assert [v.code for v in observation.violations] == ["data-node-offline"]
    assert observation.request_rebirth == (G, N)


def test_ddata_before_dbirth_and_after_ddeath() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    assert codes(tracker, ddata(1)) == ["data-device-offline"]
    tracker = SessionTracker()
    tracker.observe(nbirth())
    tracker.observe(dbirth(1))
    death = Message(f"spBv1.0/{G}/DDEATH/{N}/D", encode(Payload(timestamp=T, seq=2)))
    assert codes(tracker, death) == []
    assert codes(tracker, ddata(3)) == ["data-device-offline"]


def test_alias_only_data_without_a_birth_is_an_order_fault() -> None:
    """Without a birth a Host cannot decode alias-only DATA, but the missing birth is the
    fault and its seq still counts: the verdicts match DATA that carries its datatypes."""
    metric = Metric(alias=9, datatype=DataType.INT32, value=4, timestamp=T)
    for strip in (False, True):
        body = encode(Payload(timestamp=T, seq=1, metrics=[metric]), strip_datatypes=strip)
        tracker = SessionTracker()
        early = tracker.observe(Message(f"spBv1.0/{G}/NDATA/{N}", body))
        assert [v.code for v in early.violations] == ["data-node-offline"]
        assert early.request_rebirth == (G, N)
        tracker.observe(nbirth())
        unborn = tracker.observe(Message(f"spBv1.0/{G}/DDATA/{N}/D", body))
        assert [v.code for v in unborn.violations] == ["data-device-offline"]
        assert unborn.request_rebirth == (G, N)
        late = tracker.observe(dbirth(2))
        assert [v.code for v in late.violations] == ["dbirth-after-data"]
        garbage = tracker.observe(Message(f"spBv1.0/{G}/DDATA/{N}/D", b"\xff\xff"))
        assert [v.code for v in garbage.violations] == ["payload-invalid"]


def test_payload_over_a_decode_limit_is_a_warning_and_still_checked() -> None:
    long_name = Metric("x" * 257, alias=2, datatype=DataType.INT32, value=3, timestamp=T)
    body = encode(Payload(timestamp=T, seq=1, metrics=[long_name]))
    unlimited = SessionTracker()
    unlimited.observe(nbirth())
    assert codes(unlimited, Message(f"spBv1.0/{G}/DBIRTH/{N}/D", body)) == []
    tracker = SessionTracker(limits=GOLDEN_LIMITS)
    tracker.observe(nbirth())
    observation = tracker.observe(Message(f"spBv1.0/{G}/DBIRTH/{N}/D", body))
    assert [v.code for v in observation.violations] == ["payload-over-limit"]
    assert observation.violations[0].severity is Severity.WARNING
    assert tracker.node(G, N).devices["D"].online


def test_dbirth_before_nbirth() -> None:
    assert codes(SessionTracker(), dbirth(1)) == ["dbirth-node-offline"]


def test_alias_reuse_and_unknown_alias() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    assert "alias-duplicate" in codes(tracker, dbirth(1, alias=1))
    tracker = SessionTracker()
    tracker.observe(nbirth())
    observation = tracker.observe(ndata(1, alias=9))
    assert "metric-unknown" in [v.code for v in observation.violations]
    assert observation.request_rebirth == (G, N)


def test_alias_zero_is_an_alias() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    assert codes(tracker, dbirth(1, alias=0)) == []
    level = Metric(alias=0, datatype=DataType.INT32, value=4, timestamp=T)
    assert codes(tracker, raw(f"DDATA/{N}/D", Payload(timestamp=T, seq=2, metrics=[level]))) == []
    write = Metric(alias=0, datatype=DataType.INT32, value=5)
    assert codes(tracker, raw(f"DCMD/{N}/D", Payload(timestamp=T, metrics=[write]))) == []


def test_data_must_not_be_retained() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    assert codes(tracker, ndata(1, retain=True)) == ["retained"]


def test_datatype_mismatch_in_data() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    metric = Metric(alias=1, datatype=DataType.DOUBLE, value=1.0, timestamp=T)
    message = Message(
        f"spBv1.0/{G}/NDATA/{N}", encode(Payload(timestamp=T, seq=1, metrics=[metric]))
    )
    assert codes(tracker, message) == ["metric-datatype-mismatch"]


def test_missing_timestamps() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    metric = Metric(alias=1, datatype=DataType.FLOAT, value=1.0)
    message = Message(f"spBv1.0/{G}/NDATA/{N}", encode(Payload(seq=1, metrics=[metric])))
    observation = tracker.observe(message)
    assert {(v.code, v.severity) for v in observation.violations} == {
        ("timestamp-missing", Severity.ERROR),
        ("metric-timestamp-missing", Severity.ERROR),
        ("data-datatype-present", Severity.WARNING),
    }


def test_commands_must_not_carry_seq() -> None:
    tracker = SessionTracker()
    payload = Payload(
        timestamp=T, seq=3, metrics=[Metric("x", datatype=DataType.BOOLEAN, value=True)]
    )
    assert "seq-unexpected" in codes(tracker, Message(f"spBv1.0/{G}/NCMD/{N}", encode(payload)))
    assert "command-unknown-device" in codes(
        tracker, Message(f"spBv1.0/{G}/DCMD/{N}/X", encode(Payload(timestamp=T)))
    )


def state(online: bool, timestamp: int, qos: int = 1, retain: bool = True) -> Message:
    body = json.dumps({"online": online, "timestamp": timestamp}).encode()
    return Message("spBv1.0/STATE/h", body, qos=qos, retain=retain)


def test_state_rules() -> None:
    tracker = SessionTracker()
    assert codes(tracker, state(True, 10)) == []
    assert tracker.states["h"]["online"] is True
    assert codes(tracker, state(False, 5)) == ["state-stale"]
    assert codes(tracker, state(True, 20, qos=0)) == ["state-qos"]
    assert codes(tracker, state(True, 30, retain=False)) == []
    assert codes(tracker, Message("spBv1.0/STATE/h", b"ONLINE", 1, True)) == ["state-invalid"]
    assert codes(
        tracker, Message("spBv1.0/STATE/h", b'{"online": 1, "timestamp": 2}', 1, True)
    ) == ["state-invalid"]


@pytest.mark.parametrize("topic", ["foo/bar", "spBv1.0/G/NDATA"])
def test_invalid_topic(topic: str) -> None:
    assert codes(SessionTracker(), Message(topic, b"")) == ["topic-invalid"]


def test_observation_json_is_serialisable() -> None:
    tracker = SessionTracker()
    record = tracker.observe(ndata(1)).to_json()
    assert record["violations"][0]["code"] == "data-node-offline"
    assert record["request_rebirth"] == [G, N]
    json.dumps(record)


def test_data_without_datatypes_and_ndeath_without_datatype() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth(bdseq=2))
    tracker.observe(dbirth(1))
    by_alias = Metric(alias=1, datatype=DataType.FLOAT, value=5.0, timestamp=T)
    by_name = Metric("Level", datatype=DataType.INT32, value=-9, timestamp=T)
    node = encode(Payload(timestamp=T, seq=2, metrics=[by_alias]), strip_datatypes=True)
    device = encode(Payload(timestamp=T, seq=3, metrics=[by_name]), strip_datatypes=True)
    assert codes(tracker, Message(f"spBv1.0/{G}/NDATA/{N}", node)) == []
    observation = tracker.observe(Message(f"spBv1.0/{G}/DDATA/{N}/D", device))
    # Name lookup still decodes, but naming an aliased metric in DATA is an error.
    assert [v.code for v in observation.violations] == ["alias-name-in-data"]
    assert observation.payload is not None
    assert observation.payload.metrics[0].value == -9
    death = Payload(timestamp=T, metrics=[Metric("bdSeq", datatype=DataType.INT64, value=2)])
    message = Message(f"spBv1.0/{G}/NDEATH/{N}", encode(death, strip_datatypes=True), qos=1)
    assert codes(tracker, message) == []
    assert not tracker.node(G, N).online


# -- QoS, aliases, bdSeq, properties, order and command rules ---------------------


def raw(topic: str, payload: Payload, *, qos: int = 0, strip: bool = True) -> Message:
    return Message(f"spBv1.0/{G}/{topic}", encode(payload, strip_datatypes=strip), qos=qos)


def born() -> SessionTracker:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    tracker.observe(dbirth(1))
    return tracker


def test_every_used_code_is_registered() -> None:
    with pytest.raises(KeyError):
        Violation("no-such-code", "x")


def test_births_and_data_must_be_qos0() -> None:
    tracker = SessionTracker()
    message = nbirth()
    assert "qos-nonzero" in codes(tracker, Message(message.topic, message.payload, qos=1))
    # NDEATH (the Will) is QoS 1 by design.
    tracker = born()
    assert codes(tracker, ndeath(0)) == []


def test_metric_order_ignores_historical() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    metrics = [
        Metric(alias=1, datatype=DataType.FLOAT, value=1.0, timestamp=T + 5),
        Metric(alias=1, datatype=DataType.FLOAT, value=0.5, timestamp=T, is_historical=True),
        Metric(alias=1, datatype=DataType.FLOAT, value=2.0, timestamp=T + 1),
    ]
    assert codes(tracker, raw(f"NDATA/{N}", Payload(timestamp=T, seq=1, metrics=metrics))) == [
        "metric-order"
    ]
    metrics.pop()
    assert codes(tracker, raw(f"NDATA/{N}", Payload(timestamp=T, seq=2, metrics=metrics))) == []


def test_bdseq_must_be_int64_and_change_after_death() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth(bdseq=3))
    tracker.observe(ndeath(3))
    assert "bdseq-reused" in codes(tracker, nbirth(bdseq=3))
    tracker.observe(ndeath(3))
    assert codes(tracker, nbirth(bdseq=4)) == []
    tracker.observe(ndeath(4))
    assert codes(tracker, nbirth(bdseq=6)) == ["bdseq-not-next"]
    tracker.observe(nbirth(bdseq=255))  # a rebirth on a live session is not a restart
    tracker.observe(ndeath(255))
    assert codes(tracker, nbirth(bdseq=0)) == []
    # While dead, the Will of a connection that never reached NBIRTH explains the next
    # bdSeq; an older Will is still stale.
    tracker.observe(ndeath(0))
    assert codes(tracker, ndeath(1)) == []
    assert codes(tracker, ndeath(0)) == ["ndeath-stale"]
    assert codes(tracker, nbirth(bdseq=2)) == []
    uint = Payload(
        timestamp=T,
        seq=0,
        metrics=[
            Metric("bdSeq", datatype=DataType.UINT64, value=1, timestamp=T),
            Metric(REBIRTH, datatype=DataType.BOOLEAN, value=False, timestamp=T),
        ],
    )
    assert codes(SessionTracker(), raw(f"NBIRTH/{N}", uint, strip=False)) == [
        "nbirth-bdseq-missing"
    ]


def test_ndeath_only_carries_bdseq() -> None:
    tracker = born()
    death = Payload(
        timestamp=T,
        metrics=[
            Metric("bdSeq", datatype=DataType.INT64, value=0),
            Metric("Temp", datatype=DataType.FLOAT, value=1.0),
        ],
    )
    assert codes(tracker, raw(f"NDEATH/{N}", death, qos=1, strip=False)) == ["ndeath-extra-metrics"]


def test_alias_rules_in_births() -> None:
    def birth(*metrics: Metric) -> Message:
        base = [
            Metric("bdSeq", datatype=DataType.INT64, value=0, timestamp=T),
            Metric(REBIRTH, datatype=DataType.BOOLEAN, value=False, timestamp=T),
        ]
        return raw(
            f"NBIRTH/{N}", Payload(timestamp=T, seq=0, metrics=base + list(metrics)), strip=False
        )

    with_alias = Metric("A", alias=1, datatype=DataType.INT32, value=1, timestamp=T)
    without = Metric("B", datatype=DataType.INT32, value=1, timestamp=T)
    assert codes(SessionTracker(), birth(with_alias, without)) == ["birth-alias-missing"]
    assert codes(SessionTracker(), birth(without)) == []
    aliased_rebirth = [
        Metric("bdSeq", datatype=DataType.INT64, value=0, timestamp=T),
        Metric(REBIRTH, alias=9, datatype=DataType.BOOLEAN, value=False, timestamp=T),
        with_alias,
    ]
    message = raw(f"NBIRTH/{N}", Payload(timestamp=T, seq=0, metrics=aliased_rebirth), strip=False)
    assert codes(SessionTracker(), message) == ["rebirth-alias"]


def test_metric_names_differing_by_case_warn() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    level = Metric("temp", alias=7, datatype=DataType.INT32, value=3, timestamp=T)
    message = raw(f"DBIRTH/{N}/D", Payload(timestamp=T, seq=1, metrics=[level]), strip=False)
    observation = tracker.observe(message)
    assert [(v.code, v.severity) for v in observation.violations] == [
        ("metric-name-case-duplicate", Severity.WARNING)
    ]


def test_ids_differing_by_case_warn() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    other = nbirth()
    assert codes(tracker, Message(f"spBv1.0/{G}/NBIRTH/n", other.payload)) == ["id-case-collision"]


def test_data_form_rules() -> None:
    tracker = born()
    named = Metric("Temp", datatype=DataType.FLOAT, value=1.0, timestamp=T)
    assert codes(tracker, raw(f"NDATA/{N}", Payload(timestamp=T, seq=2, metrics=[named]))) == [
        "alias-name-in-data"
    ]
    anonymous = Metric(datatype=DataType.FLOAT, value=1.0, timestamp=T)
    assert codes(
        tracker, raw(f"NDATA/{N}", Payload(timestamp=T, seq=3, metrics=[anonymous]), strip=False)
    ) == ["metric-unnamed"]
    observation = tracker.observe(ndata(4))
    assert [(v.code, v.severity) for v in observation.violations] == [
        ("data-datatype-present", Severity.WARNING)
    ]
    assert codes(tracker, raw(f"NDATA/{N}", Payload(timestamp=T, seq=5))) == ["data-empty"]


def test_dbirth_after_data_breaks_birth_order() -> None:
    tracker = SessionTracker()
    tracker.observe(nbirth())
    assert codes(tracker, ddata(1)) == ["data-device-offline"]
    assert codes(tracker, dbirth(2)) == ["dbirth-after-data"]
    # A device attached later in a running session may birth after other devices' DATA,
    # as long as it uses fresh aliases not claimed by another metric in the session.
    tracker = born()
    tracker.observe(ndata(2))
    assert codes(tracker, dbirth(3)) == []
    other = raw(
        f"DBIRTH/{N}/D2",
        Payload(
            timestamp=T,
            seq=4,
            metrics=[Metric("Flow", alias=3, datatype=DataType.FLOAT, value=1.0, timestamp=T)],
        ),
        strip=False,
    )
    assert codes(tracker, other) == []
    # Reusing a device's own retired alias for a different metric within the same NBIRTH
    # session violates node-wide alias uniqueness, and must not clobber the original owner.
    reused = raw(
        f"DBIRTH/{N}/D",
        Payload(
            timestamp=T,
            seq=5,
            metrics=[Metric("Pressure", alias=2, datatype=DataType.FLOAT, value=2.0, timestamp=T)],
        ),
        strip=False,
    )
    assert codes(tracker, reused) == ["alias-duplicate"]
    # Original owner ("D", "Level") still owns alias 2, so re-birthing Level with alias 2 is clean.
    assert codes(tracker, dbirth(6)) == []
    # Moving Level to a fresh alias retires alias 2 so DDATA using alias 2 is rejected.
    moved = raw(
        f"DBIRTH/{N}/D",
        Payload(
            timestamp=T,
            seq=7,
            metrics=[Metric("Level", alias=4, datatype=DataType.INT32, value=3, timestamp=T)],
        ),
        strip=False,
    )
    assert codes(tracker, moved) == []
    assert codes(tracker, ddata(8)) == ["metric-unknown"]
    # Observer reconnect clears stale unborn_data_devices state.
    tracker = SessionTracker()
    tracker.observe(nbirth())
    assert codes(tracker, ddata(1)) == ["data-device-offline"]
    tracker.reconnected()
    assert tracker.node(G, N).unborn_data_devices == set()


def test_ddeath_needs_timestamp() -> None:
    tracker = born()
    message = raw(f"DDEATH/{N}/D", Payload(seq=2))
    assert codes(tracker, message) == ["timestamp-missing"]


def quality_birth(value: object, datatype: DataType | None) -> Message:
    message = pb.Payload(timestamp=T, seq=0)
    for name, kind, field, item in [
        ("bdSeq", DataType.INT64, "long_value", 0),
        (REBIRTH, DataType.BOOLEAN, "boolean_value", False),
    ]:
        metric = message.metrics.add(name=name, datatype=kind, timestamp=T)
        setattr(metric, field, item)
    metric = message.metrics.add(name="Temp", datatype=DataType.FLOAT, timestamp=T, float_value=1)
    metric.properties.keys.append("Quality")
    prop = metric.properties.values.add()
    if datatype is not None:
        prop.type = datatype
    if isinstance(value, int):
        prop.int_value = value
    elif isinstance(value, str):
        prop.string_value = value
    return Message(f"spBv1.0/{G}/NBIRTH/{N}", message.SerializeToString())


@pytest.mark.parametrize(
    ("value", "datatype", "expected"),
    [
        (192, DataType.INT32, []),
        (0, DataType.INT32, []),
        (500, DataType.INT32, []),
        (100, DataType.INT32, ["quality-invalid"]),
        (192, DataType.INT64, ["quality-invalid"]),
        ("GOOD", DataType.STRING, ["quality-invalid"]),
        (192, None, ["property-type-invalid", "quality-invalid"]),
        (192, DataType.DATASET, ["property-type-invalid", "quality-invalid"]),
    ],
)
def test_quality_property(value: object, datatype: DataType | None, expected: list[str]) -> None:
    assert codes(SessionTracker(), quality_birth(value, datatype)) == expected


def test_nested_property_types_are_checked_and_only_the_metric_quality() -> None:
    message = pb.Payload(timestamp=T, seq=0)
    for name, kind, field, item in [
        ("bdSeq", DataType.INT64, "long_value", 0),
        (REBIRTH, DataType.BOOLEAN, "boolean_value", False),
    ]:
        metric = message.metrics.add(name=name, datatype=kind, timestamp=T)
        setattr(metric, field, item)
    metric = message.metrics.add(name="Temp", datatype=DataType.FLOAT, timestamp=T, float_value=1)
    metric.properties.keys.append("set")
    nested = metric.properties.values.add(type=20).propertyset_value
    nested.keys.extend(["Quality", "untyped"])
    nested.values.add(type=DataType.STRING, string_value="GOOD")
    nested.values.add(int_value=1)
    observation = SessionTracker().observe(
        Message(f"spBv1.0/{G}/NBIRTH/{N}", message.SerializeToString())
    )
    assert [(v.code, v.detail) for v in observation.violations] == [
        ("property-type-invalid", "Temp property set/untyped: type None")
    ]


def test_command_rules() -> None:
    tracker = born()

    def ncmd(*metrics: Metric, timestamp: int | None = T) -> Message:
        return raw(f"NCMD/{N}", Payload(timestamp=timestamp, metrics=list(metrics)))

    good = Metric(REBIRTH, datatype=DataType.BOOLEAN, value=True, timestamp=T)
    assert codes(tracker, ncmd(good)) == []
    assert codes(tracker, ncmd(good, timestamp=None)) == ["timestamp-missing"]
    assert codes(tracker, ncmd()) == ["command-empty"]
    bad = Metric(REBIRTH, datatype=DataType.BOOLEAN, value=False, timestamp=T)
    assert codes(tracker, ncmd(bad)) == ["rebirth-command-invalid"]
    dcmd_rebirth = raw(f"DCMD/{N}/D", Payload(timestamp=T, metrics=[good]), strip=False)
    assert codes(tracker, dcmd_rebirth) == ["rebirth-command-invalid"]
    write = Metric(alias=1, datatype=DataType.FLOAT, value=3.0)
    assert codes(tracker, ncmd(write)) == []
    unknown = Metric(alias=42, datatype=DataType.FLOAT, value=3.0)
    observation = tracker.observe(
        raw(f"NCMD/{N}", Payload(timestamp=T, metrics=[unknown]), strip=False)
    )
    assert [(v.code, v.severity) for v in observation.violations] == [
        ("data-datatype-present", Severity.WARNING),
        ("command-metric-unknown", Severity.WARNING),
    ]
    wrong = Metric(alias=2, datatype=DataType.STRING, value="x")
    dcmd = raw(f"DCMD/{N}/D", Payload(timestamp=T, metrics=[wrong]), strip=False)
    assert codes(tracker, dcmd) == ["command-datatype-mismatch"]
    # Garbage on a command topic comes from another client: the node is not asked to rebirth.
    garbage = tracker.observe(Message(f"spBv1.0/{G}/DCMD/{N}/D", b"\xff\xff"))
    assert [v.code for v in garbage.violations] == ["payload-invalid"]
    assert garbage.request_rebirth is None
    assert tracker.observe(Message(f"spBv1.0/{G}/DDATA/{N}/D", b"\xff\xff")).request_rebirth


def test_state_retain_checked_only_with_retain_as_published() -> None:
    tracker = SessionTracker()
    body = json.dumps({"online": True, "timestamp": 1}).encode()
    live = Message("spBv1.0/STATE/h", body, qos=1, retain=False)
    assert codes(tracker, live) == []
    published = Message("spBv1.0/STATE/h", body, qos=1, retain=False, retain_as_published=True)
    assert codes(tracker, published) == ["state-not-retained"]


# -- UTC timestamps, command verbs and rebirth behaviour -----------------------------

NOW_NS = T * 1_000_000


def at(message: Message, received_ns: int) -> Message:
    return Message(message.topic, message.payload, message.qos, message.retain, received_ns)


def test_timestamps_must_be_utc() -> None:
    tracker = SessionTracker()
    assert codes(tracker, at(nbirth(), NOW_NS)) == []
    two_hours = 2 * 3600 * 1000 * 1_000_000
    assert codes(tracker, at(ndata(1), NOW_NS + two_hours)) == ["timestamp-not-utc"]
    future = Metric(alias=1, datatype=DataType.FLOAT, value=1.0, timestamp=T + 3_600_000)
    message = raw(f"NDATA/{N}", Payload(timestamp=T, seq=2, metrics=[future]))
    assert codes(tracker, at(message, NOW_NS)) == ["timestamp-not-utc"]
    command = raw(f"NCMD/{N}", Payload(timestamp=T - 3_600_000, metrics=[future]))
    assert "timestamp-not-utc" in codes(tracker, at(command, NOW_NS))


def test_commands_must_use_the_right_verb() -> None:
    tracker = born()
    node_metric = Metric(alias=1, datatype=DataType.FLOAT, value=3.0)
    device_metric = Metric(alias=2, datatype=DataType.INT32, value=3)
    assert codes(tracker, raw(f"DCMD/{N}/D", Payload(timestamp=T, metrics=[node_metric]))) == [
        "command-verb-wrong"
    ]
    assert codes(tracker, raw(f"NCMD/{N}", Payload(timestamp=T, metrics=[device_metric]))) == [
        "command-verb-wrong"
    ]
    assert codes(tracker, raw(f"DCMD/{N}/D", Payload(timestamp=T, metrics=[device_metric]))) == []


def rebirth_request(received_ns: int) -> Message:
    metric = Metric(REBIRTH, datatype=DataType.BOOLEAN, value=True, timestamp=T)
    return Message(
        f"spBv1.0/{G}/NCMD/{N}",
        encode(Payload(timestamp=T, metrics=[metric])),
        0,
        False,
        received_ns,
    )


def test_data_after_a_rebirth_request() -> None:
    tracker = born()
    tracker.observe(rebirth_request(NOW_NS))
    # In flight when the request was sent: tolerated.
    assert codes(tracker, at(ndata(2), NOW_NS + 500_000_000)) == []
    assert codes(tracker, at(ndata(3), NOW_NS + 2_000_000_000)) == ["rebirth-data-after-request"]
    assert codes(tracker, at(ndata(4), NOW_NS + 3_000_000_000)) == []  # reported once


def test_rebirth_must_re_birth_every_device() -> None:
    tracker = born()
    tracker.observe(rebirth_request(NOW_NS))
    assert codes(tracker, nbirth()) == []
    assert codes(tracker, ndata(1)) == ["rebirth-incomplete"]
    tracker = born()
    tracker.observe(rebirth_request(NOW_NS))
    tracker.observe(nbirth())
    tracker.observe(dbirth(1))
    assert codes(tracker, ndata(2)) == []


def ddeath(seq: int, device: str = "D") -> Message:
    return Message(
        f"spBv1.0/{G}/DDEATH/{N}/{device}", encode(Payload(timestamp=T, seq=seq, metrics=[]))
    )


def test_after_the_observer_reconnects_a_node_is_unknown_not_faulty() -> None:
    """Whatever a node did while the observer was away went unseen: its DATA asks for a
    rebirth without blame, and a birth with any bdSeq starts a clean session."""
    tracker = SessionTracker()
    for message in [nbirth(), dbirth(1), ddata(2)]:
        assert codes(tracker, message) == []
    tracker.reconnected()
    node = tracker.node(G, N)
    assert not node.online
    assert node.unknown
    for late in [ddata(7), dbirth(8), ddeath(9)]:
        assert codes(tracker, late) == []
    assert tracker.observe(ndata(10)).request_rebirth is None  # asked once already
    assert codes(tracker, nbirth(bdseq=5)) == []
    assert node.online
    assert not node.unknown
    for message in [dbirth(1), ddata(2)]:
        assert codes(tracker, message) == []


def test_data_from_an_unknown_node_requests_one_rebirth() -> None:
    tracker = SessionTracker()
    assert codes(tracker, nbirth()) == []
    tracker.reconnected()
    assert tracker.observe(ndata(4)).request_rebirth == (G, N)


def test_after_the_observer_reconnects_any_death_is_taken_as_is() -> None:
    tracker = SessionTracker()
    assert codes(tracker, nbirth(bdseq=0)) == []
    tracker.reconnected()
    # The Will of a connection the observer never saw (bdSeq 3) ends the unknown state.
    assert codes(tracker, ndeath(3)) == []
    node = tracker.node(G, N)
    assert not node.online
    assert not node.unknown
    assert node.dead_bdseq == 3
    assert codes(tracker, nbirth(bdseq=4)) == []


def test_offline_nodes_are_unknown_too_after_the_observer_reconnects() -> None:
    """A broker that stops sends a node's Will to an observer still connected; the node may
    then come back, with any bdSeq, before the observer does."""
    tracker = SessionTracker()
    for message in [nbirth(bdseq=0), ndeath(0)]:
        assert codes(tracker, message) == []
    tracker.reconnected()
    assert tracker.node(G, N).unknown
    observation = tracker.observe(ndata(5))
    assert observation.violations == []
    assert observation.request_rebirth == (G, N)
    assert codes(tracker, nbirth(bdseq=2)) == []


def test_an_unknown_node_that_ignores_the_rebirth_request_is_reported() -> None:
    tracker = born()
    tracker.reconnected()
    tracker.observe(rebirth_request(NOW_NS))
    assert codes(tracker, at(ndata(7), NOW_NS + 500_000_000)) == []  # in flight
    assert codes(tracker, at(ndata(8), NOW_NS + 2_000_000_000)) == ["rebirth-data-after-request"]
    assert codes(tracker, at(ndata(9), NOW_NS + 3_000_000_000)) == []  # reported once
