"""`spbcheck record`: a scenario's wire traffic without a broker."""

from __future__ import annotations

import base64
import filecmp
import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from spbcheck.cli import app
from spbcheck.codec import DataType, Typed, decode
from spbcheck.record import START_MS, record
from spbcheck.scenario import Scenario, load_scenario
from spbcheck.session import SessionTracker

ROOT = Path(__file__).parents[1]
SCENARIOS = sorted((ROOT / "scenarios").glob("*.yaml"))
runner = CliRunner()


def test_committed_recordings_are_current(tmp_path: Path) -> None:
    result = runner.invoke(app, ["record", *map(str, SCENARIOS), "--output", str(tmp_path)])
    assert result.exit_code == 0, result.output
    names = sorted(p.name for p in tmp_path.iterdir())
    assert sorted(p.name for p in (ROOT / "recordings").iterdir()) == names
    _, mismatch, errors = filecmp.cmpfiles(tmp_path, ROOT / "recordings", names, shallow=False)
    assert (mismatch, errors) == ([], [])


def test_partial_updates_and_history_on_rebirth() -> None:
    messages = record(load_scenario(ROOT / "scenarios/structured.yaml"))
    original = decode(messages[1].payload).metrics
    types: dict[int | str, DataType] = {
        m.alias: m.datatype for m in original if m.alias is not None and m.datatype is not None
    }
    update = decode(messages[2].payload, types).metrics[0].value
    assert isinstance(update, dict)
    assert len(update["metrics"]) == 1
    assert decode(messages[3].payload, types).metrics[0].is_historical
    drive, table, config = decode(messages[5].payload).metrics
    assert isinstance(drive.value, dict)
    assert [m["value"] for m in drive.value["metrics"]] == [1600, True]
    assert table.value == original[1].value
    assert config.value == b"\x00\x01\xff"


def test_nested_template_changes_survive_rebirth(nested_template: Scenario) -> None:
    messages = record(nested_template)
    tracker = SessionTracker()
    assert [v.code for message in messages for v in tracker.observe(message).violations] == []
    latest = decode(messages[-1].payload).metrics[-1].value
    assert isinstance(latest, dict)
    assert [(m["name"], m["value"]) for m in latest["metrics"][0]["value"]["metrics"]] == [
        ("speed", 3),
        ("power", 2),
    ]


def test_properties_are_repeated_only_on_births() -> None:
    messages = record(load_scenario(ROOT / "scenarios/birth-properties.yaml"))
    for index in (0, 3):
        assert decode(messages[index].payload).metrics[-1].properties == {"readOnly": True}
        voltage = decode(messages[index + 1].payload).metrics[0]
        assert voltage.properties == {
            "engUnit": "V",
            "minimum": Typed(DataType.INT32, 0),
            "maximum": 300.0,
        }
        assert voltage.value == (230.5 if index == 0 else 231.0)
    data = decode(messages[2].payload, {2: DataType.FLOAT}).metrics[0]
    assert data.name is None
    assert data.alias == 2
    assert data.properties == {}


def test_recording_keeps_order_seq_clock_and_the_will() -> None:
    messages = record(load_scenario(ROOT / "scenarios/meter.yaml"))
    assert [m.topic.split("/", 2)[2] for m in messages] == [
        "NBIRTH/meter-1",
        "DBIRTH/meter-1/phase-a",
        "DDATA/meter-1/phase-a",
        "DDATA/meter-1/phase-a",
        "DDEATH/meter-1/phase-a",
        "DBIRTH/meter-1/phase-a",
        "DDATA/meter-1/phase-a",
        "NDEATH/meter-1",
    ]
    births = [decode(m.payload) for m in messages[:2]]
    assert [p.seq for p in births] == [0, 1]
    assert births[0].timestamp == START_MS + 2  # the Will at CONNECT took the first tick
    # The scenario's 0.2 s sleep moves the clock between the two DDATA.
    # Aliases count from 1 over the node metric (Firmware) and then the device's metrics.
    types: dict[int | str, DataType] = {2: DataType.FLOAT, 3: DataType.DOUBLE}
    first, second = (decode(m.payload, types) for m in messages[2:4])
    assert first.timestamp is not None
    assert second.timestamp is not None
    assert second.timestamp - first.timestamp == 201
    will = messages[-1]
    assert (will.qos, will.retain) == (1, False)


def test_jsonl_lines_carry_base64_payloads(tmp_path: Path) -> None:
    scenario = str(ROOT / "scenarios/faults-retained.yaml")
    assert runner.invoke(app, ["record", scenario, "--output", str(tmp_path)]).exit_code == 0
    text = (tmp_path / "faults-retained.jsonl").read_text(encoding="utf-8")
    lines = [json.loads(line) for line in text.splitlines()]
    assert [line["retain"] for line in lines] == [False, False, True]
    assert decode(base64.b64decode(lines[0]["payload"])).seq == 0


def test_a_scenario_waiting_for_a_primary_host_cannot_be_recorded() -> None:
    scenario = load_scenario(ROOT / "scenarios/meter.yaml").model_copy(
        update={"primary_host_id": "host"}
    )
    with pytest.raises(ValueError, match="primary_host_id"):
        record(scenario)
