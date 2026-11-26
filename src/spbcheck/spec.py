"""Sparkplug 3.0 normative requirements (tck-ids) and spbcheck coverage of them.

The requirement list is extracted once from the Eclipse Sparkplug specification
(pinned tag, see `SPEC_SOURCE`) into `spec/sparkplug-3.0.0-requirements.json`.
Each spbcheck violation code declares the requirement IDs it checks in
`spbcheck.codes`. `coverage.yaml` gives a reasoned status for every requirement
that no code covers. `COVERAGE.md` is generated from all three.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from spbcheck.codes import CODES

#: The spbcheck checkout these files live in. The commands that use them maintain the
#: checkout, so an installed spbcheck has none of them (see `in_checkout`).
ROOT = Path(__file__).resolve().parents[2]
REQUIREMENTS = ROOT / "spec" / "sparkplug-3.0.0-requirements.json"
COVERAGE_YAML = ROOT / "coverage.yaml"
COVERAGE_MD = ROOT / "COVERAGE.md"


def in_checkout() -> bool:
    """spbcheck runs from a checkout (an editable install), not from an installed wheel."""
    return COVERAGE_YAML.is_file()


SPEC_SOURCE = {
    "repository": "https://github.com/eclipse-sparkplug/sparkplug",
    "tag": "v3.0.0",
    "commit": "8b76877131203e88eaa9f5415e6a55f1a8470d74",
}

Role = Literal["edge", "host", "broker", "infrastructure"]
ROLE_NAMES: dict[str, str] = {
    "edge": "Edge Node",
    "host": "Host Application",
    "infrastructure": "Infrastructure and shared payload rules",
    "broker": "MQTT Server",
}

_REQUIREMENT = re.compile(
    r"\[tck-testable (tck-id-[\w-]+)\]#\[yellow-background\]\*\[[\w-]+\] (.*?)\*#"
)
_TCK_ID = re.compile(r"\bID_([A-Z0-9_]+)\b")


@dataclass(frozen=True)
class Requirement:
    id: str
    text: str
    level: str
    role: Role
    chapter: str


def _level(text: str) -> str:
    for word in ("MUST NOT", "MUST", "SHOULD NOT", "SHOULD", "MAY"):
        if word in text:
            return word
    raise ValueError(f"no normative keyword in: {text}")


def extract(spec_checkout: Path) -> list[Requirement]:
    """Read the pinned specification and TCK sources from a checkout of the spec repo."""
    chapters = sorted((spec_checkout / "specification/src/main/asciidoc/chapters").glob("*.adoc"))
    tck = spec_checkout / "tck/src/main/java/org/eclipse/sparkplug/tck/test"

    def tck_ids(paths: Iterable[Path]) -> set[str]:
        found: set[str] = set()
        for path in paths:
            for name in _TCK_ID.findall(path.read_text(encoding="utf-8")):
                found.add("tck-id-" + name.lower().replace("_", "-"))
        return found

    roles: dict[str, set[str]] = {
        "edge": tck_ids((tck / "edge").rglob("*.java")),
        "host": tck_ids((tck / "host").rglob("*.java")),
        "broker": tck_ids((tck / "broker").rglob("*.java")),
    }
    result: list[Requirement] = []
    seen: set[str] = set()
    for chapter in chapters:
        text = re.sub(r"\s+", " ", chapter.read_text(encoding="utf-8"))
        for req_id, body in _REQUIREMENT.findall(text):
            if req_id in seen:
                raise ValueError(f"duplicate requirement {req_id}")
            seen.add(req_id)
            key = req_id.lower()
            # The TCK test folder decides the role; ids checked only by the passive
            # TCK monitor (or nowhere) apply to the whole infrastructure.
            role: Role = (
                "edge"
                if key in roles["edge"]
                else "host"
                if key in roles["host"]
                else "broker"
                if key in roles["broker"]
                else "infrastructure"
            )
            result.append(
                Requirement(
                    req_id, body.strip(), _level(body), role, chapter.stem.split("_", 2)[-1]
                )
            )
    return result


def write_requirements(requirements: list[Requirement], path: Path = REQUIREMENTS) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "source": SPEC_SOURCE,
        "requirements": [r.__dict__ for r in requirements],
    }
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def load_requirements(path: Path = REQUIREMENTS) -> list[Requirement]:
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return [Requirement(**item) for item in data["requirements"]]


# -- coverage ------------------------------------------------------------------------

Status = Literal["covered", "partial", "planned", "service-test", "out-of-scope"]


class Entry(BaseModel):
    """A reasoned status for a requirement that no violation code fully covers."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    status: Literal["partial", "planned", "service-test", "out-of-scope"]
    reason: str = Field(min_length=10)


class CoverageFile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    requirements: dict[str, Entry]


def load_coverage(path: Path = COVERAGE_YAML) -> CoverageFile:
    with path.open(encoding="utf-8") as handle:
        return CoverageFile.model_validate(yaml.safe_load(handle))


@dataclass(frozen=True)
class Row:
    requirement: Requirement
    status: Status
    codes: tuple[str, ...]
    note: str


def code_index() -> dict[str, list[str]]:
    """Requirement id → violation codes that check it."""
    index: dict[str, list[str]] = {}
    for code, spec in sorted(CODES.items()):
        for req in spec.requirements:
            index.setdefault(req, []).append(code)
    return index


class CoverageError(ValueError):
    """The coverage data is inconsistent with the specification or the codes."""


def rows(requirements: list[Requirement], coverage: CoverageFile) -> list[Row]:
    known = {r.id for r in requirements}
    index = code_index()
    problems: list[str] = []
    for req in index:
        if req not in known:
            problems.append(f"code(s) {index[req]} reference unknown requirement {req}")
    for req in coverage.requirements:
        if req not in known:
            problems.append(f"coverage.yaml lists unknown requirement {req}")
    result: list[Row] = []
    for requirement in requirements:
        codes = tuple(index.get(requirement.id, ()))
        entry = coverage.requirements.get(requirement.id)
        if entry is None:
            if not codes:
                problems.append(f"{requirement.id} has no code and no coverage.yaml entry")
                continue
            result.append(Row(requirement, "covered", codes, ""))
            continue
        if entry.status in ("partial",) and not codes:
            problems.append(f"{requirement.id} is partial but no code references it")
        if entry.status in ("planned", "service-test", "out-of-scope") and codes:
            problems.append(f"{requirement.id} is {entry.status} but codes {codes} check it")
        result.append(Row(requirement, entry.status, codes, entry.reason))
    if problems:
        raise CoverageError("\n".join(problems))
    return result


def render(table: list[Row]) -> str:
    statuses: list[Status] = ["covered", "partial", "planned", "service-test", "out-of-scope"]
    lines = [
        "# spbcheck coverage of Sparkplug 3.0",
        "",
        "Generated by `uv run spbcheck coverage` from `spec/sparkplug-3.0.0-requirements.json`, "
        "the violation codes in `src/spbcheck/codes.py` and `coverage.yaml`. Do not edit by hand.",
        "",
        f"Source: {SPEC_SOURCE['repository']} tag `{SPEC_SOURCE['tag']}` "
        f"(`{SPEC_SOURCE['commit'][:12]}`). Roles come from the TCK test folders.",
        "",
        "Statuses:",
        "- **covered**: spbcheck checks it (violation codes listed).",
        "- **partial**: spbcheck checks the observable part; the note says what remains and where.",
        "- **planned**: not checked yet; the note says what is missing.",
        "- **service-test**: not observable on the wire; test it inside the implementation.",
        "- **out-of-scope**: not a rule for a Sparkplug client, or nothing to violate.",
        "",
        "## Summary",
        "",
        "| Role | " + " | ".join(statuses) + " | total |",
        "| --- | " + " | ".join("---:" for _ in statuses) + " | ---: |",
    ]
    for role in ROLE_NAMES:
        count = Counter(row.status for row in table if row.requirement.role == role)
        total = sum(count.values())
        lines.append(
            f"| {ROLE_NAMES[role]} | "
            + " | ".join(str(count.get(s, 0)) for s in statuses)
            + f" | {total} |"
        )
    count = Counter(row.status for row in table)
    lines.append(
        "| **All** | "
        + " | ".join(f"**{count.get(s, 0)}**" for s in statuses)
        + f" | **{len(table)}** |"
    )
    must = [r for r in table if r.requirement.level in ("MUST", "MUST NOT")]
    must_count = Counter(r.status for r in must)
    lines += [
        "",
        f"MUST and MUST NOT requirements: {len(must)}; covered {must_count.get('covered', 0)}, "
        f"partial {must_count.get('partial', 0)}.",
    ]
    for role in ROLE_NAMES:
        role_rows = [r for r in table if r.requirement.role == role]
        if not role_rows:
            continue
        lines += [
            "",
            f"## {ROLE_NAMES[role]}",
            "",
            "| Requirement | Level | Status | Checked by / note |",
            "| --- | --- | --- | --- |",
        ]
        for row in role_rows:
            parts = [f"`{c}`" for c in row.codes]
            if row.note:
                parts.append(row.note)
            detail = "; ".join(parts).replace("|", "\\|")
            req = row.requirement
            lines.append(f"| `{req.id[7:]}` | {req.level} | {row.status} | {detail} |")
    return "\n".join(lines) + "\n"


def generate() -> str:
    return render(rows(load_requirements(), load_coverage()))
