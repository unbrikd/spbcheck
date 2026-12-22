import json
from collections.abc import Mapping
from pathlib import Path

import pytest
from pydantic import ValidationError

from spbcheck.codec import DataType
from spbcheck.scenario import DataStep, RawStep, Scenario, load_scenario

EXAMPLES = Path(__file__).parents[1] / "scenarios"


@pytest.mark.parametrize("path", sorted(EXAMPLES.glob("*.yaml")), ids=lambda p: p.name)
def test_examples_load(path: Path) -> None:
    load_scenario(path)


def test_datatype_names_and_values() -> None:
    scenario = Scenario.model_validate(
        {
            "group": "g",
            "node": "n",
            "devices": [
                {
                    "id": "d",
                    "metrics": [{"name": "b", "datatype": "bytes", "value": {"base64": "AQ=="}}],
                }
            ],
            "steps": [{"action": "data", "device": "d", "values": {"b": {"base64": "Ag=="}}}],
        }
    )
    assert scenario.devices[0].metrics[0].datatype is DataType.BYTES
    assert scenario.devices[0].metrics[0].initial == b"\x01"
    assert isinstance(scenario.steps[0], DataStep)


def test_array_metrics_take_lists() -> None:
    scenario = Scenario.model_validate(
        {
            "group": "g",
            "node": "n",
            "node_metrics": [{"name": "a", "datatype": "Int16Array", "value": [-1, 2]}],
        }
    )
    assert scenario.node_metrics[0].initial == [-1, 2]


@pytest.mark.parametrize(
    "change",
    [
        {"group": "a/b"},
        {"node_metrics": [{"name": "x", "datatype": "dataset", "value": 1}]},
        {"node_metrics": [{"name": "x", "datatype": "file", "metadata": {"size": -1}}]},
        {"node_metrics": [{"name": "x", "datatype": "nope"}]},
        {"node_metrics": [{"name": "x", "datatype": "Int8Array", "value": [300]}]},
        {"node_metrics": [{"name": "x", "datatype": "Int8Array", "value": 1}]},
        {"steps": [{"action": "data", "values": {"missing": 1}}]},
        {"steps": [{"action": "dbirth", "device": "ghost"}]},
        {"steps": [{"action": "explode"}]},
        {"devices": [{"id": "d"}, {"id": "d"}]},
        {"unexpected": True},
    ],
)
def test_invalid_scenarios(change: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Scenario.model_validate({"group": "g", "node": "n", **change})


SENSOR = {"id": "d", "metrics": [{"name": "t", "datatype": "Float", "value": 1.0}]}


def with_sensor(*steps: Mapping[str, object]) -> dict[str, object]:
    return {"group": "g", "node": "n", "devices": [SENSOR], "steps": list(steps)}


@pytest.mark.parametrize(
    "step",
    [
        {"action": "nbirth", "bdseq": -1},
        {"action": "nbirth", "bdseq": 2**63},
        {"action": "ndeath", "bdseq": "x"},
        {"action": "data", "device": "d", "values": {"t": "warm"}},
        {"action": "data", "device": "d", "values": {"t": 1.5}, "datatypes": {"t": "Int32"}},
        {"action": "data", "device": "d", "values": {"t": 1}, "datatypes": {"t": "DataSet"}},
        {"action": "data", "device": "d", "values": {"t": 1}, "aliases": {"t": -1}},
        {"action": "data", "device": "d", "values": {"t": 1}, "aliases": {"other": 5}},
        {"action": "raw", "type": "DDATA", "payload": {"base64": ""}},
        {"action": "raw", "type": "NDATA", "device": "d", "payload": {"base64": ""}},
        {"action": "raw", "type": "STATE", "payload": {"base64": ""}},
        {"action": "raw", "type": "NDATA", "payload": {"base64": "not base64!"}},
        {"action": "raw", "type": "NDATA", "payload": {"hex": "00"}},
        {"action": "raw", "type": "NDATA", "payload": {"file": "missing.bin"}},
        {"action": "raw", "type": "NDATA", "payload": "AA=="},
    ],
)
def test_invalid_fault_steps(step: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Scenario.model_validate(with_sensor(step))


@pytest.mark.parametrize("bad", [{"type": "UINT8", "value": 256}, [1], {"type": [], "value": 2}])
def test_invalid_birth_properties(bad: object) -> None:
    metric = {"name": "x", "datatype": "Int32", "properties": {"maximum": bad}}
    with pytest.raises(ValidationError, match="invalid birth properties"):
        Scenario.model_validate({"group": "g", "node": "n", "node_metrics": [metric]})


def test_initial_value_must_fit_its_datatype() -> None:
    with pytest.raises(ValidationError, match="INT32 needs an int"):
        Scenario.model_validate(
            {
                "group": "g",
                "node": "n",
                "node_metrics": [{"name": "x", "datatype": "Int32", "value": "1"}],
            }
        )


def test_raw_payload_file_is_relative_to_the_scenario(tmp_path: Path) -> None:
    (tmp_path / "payloads").mkdir()
    (tmp_path / "payloads/blob.bin").write_bytes(b"\x01\x02")
    raw = {
        "action": "raw",
        "type": "DDATA",
        "device": "d",
        "payload": {"file": "payloads/blob.bin"},
    }
    (tmp_path / "s.yaml").write_text(json.dumps(with_sensor(raw)))
    step = load_scenario(tmp_path / "s.yaml").steps[0]
    assert isinstance(step, RawStep)
    assert step.payload == b"\x01\x02"
    inline = {"action": "raw", "type": "NDATA", "payload": {"base64": "AQI="}, "retain": True}
    step = Scenario.model_validate(with_sensor(inline)).steps[0]
    assert isinstance(step, RawStep)
    assert (step.payload, step.retain, step.qos) == (b"\x01\x02", True, 0)
