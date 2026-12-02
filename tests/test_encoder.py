"""Cross-check another implementation's encoder: it encodes every golden case, and
spbcheck must decode each one to the case's JSON, with each metric value and property
in the protobuf field the golden case uses (other decoders, such as Tahu, are strict).

The encoder is a program run as `ENCODER <golden dir> <output dir>` that writes
`<case>.bin` for every `<case>.json` in the golden dir (but `invalid.json`). Set
SPBCHECK_ENCODER to its path and run `uv run pytest -m encoder`.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from spbcheck.codec import DataType, decode, payload_to_json
from spbcheck.proto import sparkplug_b_pb2 as pb

pytestmark = pytest.mark.encoder

GOLDEN = Path(__file__).parents[1] / "golden"


def _wire(data: bytes) -> list[tuple[str | None, list[tuple[str, int, str | None]]]]:
    """Each metric's value field and every property's path, type and value field, nested
    ones too, in key order. UInt32 may travel in `long_value`, as Tahu writes it (see
    docs/golden.md)."""

    def field(datatype: int, kind: str | None) -> str | None:
        return "int_value" if datatype == DataType.UINT32 and kind == "long_value" else kind

    def walk(properties: pb.Payload.PropertySet, path: str) -> list[tuple[str, int, str | None]]:
        result: list[tuple[str, int, str | None]] = []
        for key, value in sorted(
            zip(properties.keys, properties.values, strict=True), key=lambda kv: kv[0]
        ):
            kind = value.WhichOneof("value")
            result.append((f"{path}{key}", value.type, field(value.type, kind)))
            if kind == "propertyset_value":
                result += walk(value.propertyset_value, f"{path}{key}/")
            elif kind == "propertysets_value":
                for index, item in enumerate(value.propertysets_value.propertyset):
                    result += walk(item, f"{path}{key}[{index}]/")
        return result

    message = pb.Payload()
    message.ParseFromString(data)
    return [
        (field(metric.datatype, metric.WhichOneof("value")), walk(metric.properties, ""))
        for metric in message.metrics
    ]


@pytest.fixture(scope="module")
def encoder() -> Path:
    path = os.environ.get("SPBCHECK_ENCODER")
    if not path:
        pytest.skip("set SPBCHECK_ENCODER to run the encoder cross-check")
    return Path(path)


def test_spbcheck_decodes_what_the_encoder_wrote(encoder: Path, tmp_path: Path) -> None:
    subprocess.run([str(encoder), str(GOLDEN), str(tmp_path)], check=True, timeout=60)
    cases = sorted(p.stem for p in GOLDEN.glob("*.json") if p.name != "invalid.json")
    assert sorted(p.stem for p in tmp_path.glob("*.bin")) == cases
    for name in cases:
        ours = payload_to_json(decode((tmp_path / f"{name}.bin").read_bytes()))
        expected = json.loads((GOLDEN / f"{name}.json").read_text(encoding="utf-8"))
        assert ours == expected, name
        written = (tmp_path / f"{name}.bin").read_bytes()
        assert _wire(written) == _wire((GOLDEN / f"{name}.bin").read_bytes()), name
