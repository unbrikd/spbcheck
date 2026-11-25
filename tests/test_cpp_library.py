"""Cross-check the C++ shared library (common/sparkplug) from the spbcheck side.

The C++ tests already decode every golden payload. This is the other direction: the
C++ library encodes each golden case and spbcheck must decode it to the same JSON.
`make test` builds the encoder; set SPKB_GOLDEN_ENCODE to its path to run this.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from spbcheck.codec import decode, payload_to_json

pytestmark = pytest.mark.cpp

ROOT = Path(__file__).parents[1]
GOLDEN = ROOT / "golden"


@pytest.fixture(scope="module")
def encoder() -> Path:
    path = os.environ.get("SPKB_GOLDEN_ENCODE")
    if not path:
        if os.environ.get("CI"):
            pytest.fail("set SPKB_GOLDEN_ENCODE to the built sparkplug_golden_encode")
        pytest.skip("set SPKB_GOLDEN_ENCODE to run the C++ cross-check")
    return Path(path)


def test_spbcheck_decodes_what_the_cpp_library_encodes(encoder: Path, tmp_path: Path) -> None:
    subprocess.run([str(encoder), str(GOLDEN), str(tmp_path)], check=True, timeout=60)
    cases = sorted(p.stem for p in GOLDEN.glob("*.json") if p.name != "invalid.json")
    assert sorted(p.stem for p in tmp_path.glob("*.bin")) == cases
    for name in cases:
        ours = payload_to_json(decode((tmp_path / f"{name}.bin").read_bytes()))
        expected = json.loads((GOLDEN / f"{name}.json").read_text(encoding="utf-8"))
        assert ours == expected, name
        # Same bytes as spbcheck: the protobuf field choice (UInt32 in int_value) is exact.
        assert (tmp_path / f"{name}.bin").read_bytes() == (GOLDEN / f"{name}.bin").read_bytes(), (
            name
        )
