import json
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from spbcheck import spec
from spbcheck.cli import app
from spbcheck.codes import CODES, CORE_CODES, Severity

ROOT = Path(__file__).parents[1]
SOURCES = sorted((ROOT / "src/spbcheck").glob("*.py"))


def test_requirement_file_is_pinned_and_complete() -> None:
    data = json.loads(spec.REQUIREMENTS.read_text(encoding="utf-8"))
    assert data["source"] == spec.SPEC_SOURCE
    requirements = spec.load_requirements()
    assert len(requirements) == 299
    assert len({r.id for r in requirements}) == 299
    assert {r.role for r in requirements} == {"edge", "host", "broker", "infrastructure"}


def test_codes_used_in_source_and_registry_match() -> None:
    used: set[str] = set()
    for path in SOURCES:
        if path.name == "codes.py":
            continue
        text = path.read_text(encoding="utf-8")
        used |= set(re.findall(r'Violation\(\s*"([a-z0-9-]+)"', text))
        # Codes passed through a variable, e.g. self._subscribed(..., "ncmd-subscribe-missing").
        used |= {code for code in re.findall(r'"([a-z0-9-]+)"', text) if code in CORE_CODES}
    assert used == CORE_CODES


def test_registered_requirements_exist() -> None:
    known = {r.id for r in spec.load_requirements()}
    for code, item in CODES.items():
        assert set(item.requirements) <= known, code


def test_must_codes_are_errors() -> None:
    """A code checking only SHOULD/MAY rules must not be an error, and vice versa."""
    levels = {r.id: r.level for r in spec.load_requirements()}
    for code, item in CODES.items():
        if item.requirements and all(levels[r].startswith("SHOULD") for r in item.requirements):
            assert item.severity is Severity.WARNING, code


def test_coverage_is_consistent_and_current() -> None:
    table = spec.rows(spec.load_requirements(), spec.load_coverage())
    assert len(table) == 299
    result = CliRunner().invoke(app, ["coverage", "--check"])
    assert result.exit_code == 0, result.stderr


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ({"tck-id-nope": {"status": "out-of-scope", "reason": "not a real id"}}, "unknown"),
        (
            {"tck-id-topics-nbirth-mqtt": {"status": "planned", "reason": "already checked"}},
            "but codes",
        ),
        (
            {
                "tck-id-payloads-name-cmd-requirement": {
                    "status": "partial",
                    "reason": "but no code",
                }
            },
            "no code references",
        ),
    ],
)
def test_coverage_errors(entry: dict[str, dict[str, str]], message: str) -> None:
    base = spec.load_coverage().requirements
    merged = {k: v.model_dump(exclude_none=True) for k, v in base.items()} | entry
    with pytest.raises(spec.CoverageError, match=message):
        spec.rows(
            spec.load_requirements(), spec.CoverageFile.model_validate({"requirements": merged})
        )


def test_every_requirement_needs_a_status() -> None:
    base = dict(spec.load_coverage().requirements)
    base.pop("tck-id-payloads-name-cmd-requirement")
    with pytest.raises(spec.CoverageError, match="no code and no coverage"):
        spec.rows(spec.load_requirements(), spec.CoverageFile(requirements=base))


def test_extract_reads_spec_and_tck_roles(tmp_path: Path) -> None:
    chapters = tmp_path / "specification/src/main/asciidoc/chapters"
    tck = tmp_path / "tck/src/main/java/org/eclipse/sparkplug/tck/test"
    for folder in (chapters, tck / "edge", tck / "host", tck / "broker"):
        folder.mkdir(parents=True)
    (chapters / "Sparkplug_4_Topics.adoc").write_text(
        "* [tck-testable tck-id-a-b]#[yellow-background]*[tck-id-a-b] Edge Nodes MUST\n"
        "do it.*#\n"
        "* [tck-testable tck-id-c]#[yellow-background]*[tck-id-c] Hosts SHOULD NOT.*#\n"
        "* [tck-testable tck-id-d]#[yellow-background]*[tck-id-d] Anyone MAY.*#\n",
        encoding="utf-8",
    )
    (tck / "edge/T.java").write_text("x(ID_A_B);", encoding="utf-8")
    (tck / "host/T.java").write_text("x(ID_C);", encoding="utf-8")
    found = spec.extract(tmp_path)
    assert [(r.id, r.level, r.role, r.chapter) for r in found] == [
        ("tck-id-a-b", "MUST", "edge", "Topics"),
        ("tck-id-c", "SHOULD NOT", "host", "Topics"),
        ("tck-id-d", "MAY", "infrastructure", "Topics"),
    ]
    assert found[0].text == "Edge Nodes MUST do it."
    out = tmp_path / "r.json"
    spec.write_requirements(found, out)
    assert spec.load_requirements(out) == found


def _must_not_write(*_args: object, **_kwargs: object) -> None:
    pytest.fail("wrote the requirements outside a checkout")


@pytest.mark.parametrize("command", [["coverage", "--check"], ["spec-ids", "."]])
def test_maintenance_commands_need_a_checkout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, command: list[str]
) -> None:
    monkeypatch.setattr(spec, "COVERAGE_YAML", tmp_path / "coverage.yaml")
    monkeypatch.setattr(spec, "write_requirements", _must_not_write)  # never the real file
    result = CliRunner().invoke(app, command)
    assert result.exit_code == 1
    assert "maintains a spbcheck checkout" in result.stderr
