"""Plugins add commands and checks through the `spbcheck.plugins` entry point group."""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator
from importlib.metadata import EntryPoint

import pytest
import typer
from typer.testing import CliRunner

from spbcheck import cli, plugins
from spbcheck.cli import app
from spbcheck.codec import DataType, Metric, Payload, Value, encode
from spbcheck.codes import CODES, CodeSpec, Severity
from spbcheck.node_sim import Write
from spbcheck.session import Check, Message, NodeSession, Observation, SessionTracker, Violation
from spbcheck.topic import Topic

T = 1_700_000_000_000


def _hello() -> None:
    typer.echo("hi")


def _register_hello(target: typer.Typer) -> None:
    target.command("hello")(_hello)


class Audit(Check):
    """Reports a birth metric named `Bad`, counts commands, and echoes each DATA metric."""

    def __init__(self) -> None:
        self.commands: list[tuple[str, int]] = []

    def birth(self, result: Observation, topic: Topic, payload: Payload) -> None:
        if any(metric.name == "Bad" for metric in payload.metrics):
            result.violations.append(Violation("audit-bad-name", f"{topic.message_type}"))

    def command(
        self, result: Observation, session: NodeSession, topic: Topic, payload: Payload
    ) -> None:
        self.commands.append((topic.node or "", len(session.metrics)))

    def data_metric(self, result: Observation, topic: Topic, metric: Metric, name: str) -> None:
        result.extra.setdefault("audited", []).append(name)
        result.extra["topic"] = "not this one"  # the tracker's own key wins


AUDIT_CODES = {"audit-bad-name": CodeSpec(Severity.WARNING, "A metric is named Bad.", ())}
GOOD = plugins.Plugin(name="hello", register_cli=_register_hello)
AUDIT = plugins.Plugin(name="audit", checks={"audit": Audit}, codes=AUDIT_CODES)
SAME_CHECK = plugins.Plugin(name="again", checks={"audit": Audit})


def _ack(write: Write) -> dict[str, Value]:
    return {"Ack": write.name}


ACK = plugins.Plugin(name="ack", responders={"ack": _ack})
SAME_RESPONDER = plugins.Plugin(name="ack-again", responders={"ack": _ack})
CORE_CODE = plugins.Plugin(name="core", codes={"seq-gap": AUDIT_CODES["audit-bad-name"]})
SPARKPLUG_CODE = plugins.Plugin(
    name="claims", codes={"claims-x": CodeSpec(Severity.ERROR, "x", ("tck-id-x",))}
)
NOT_A_PLUGIN = object()


@pytest.fixture(autouse=True)
def _codes() -> Iterator[None]:
    """Plugin codes go into the shared registry: put it back after each test."""
    saved = dict(CODES)
    yield
    CODES.clear()
    CODES.update(saved)


def _entry(name: str, attribute: str) -> EntryPoint:
    return EntryPoint(name=name, value=f"{__name__}:{attribute}", group=plugins.GROUP)


def _install(monkeypatch: pytest.MonkeyPatch, *entries: EntryPoint) -> None:
    monkeypatch.setattr(plugins, "installed", lambda: list(entries))


def test_the_edgex_plugin_is_installed_in_the_dev_environment() -> None:
    assert "edgex" in [entry.name for entry in plugins.installed()]
    result = CliRunner().invoke(app, ["edgex-device", "--help"])
    assert result.exit_code == 0, result.output


def test_a_plugin_loads_whatever_is_imported_first() -> None:
    """A plugin module imported before the CLI must not leave the plugin half loaded."""
    code = "from spbcheck_edgex.cli import edgex_device; from spbcheck.cli import app"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert "not loaded" not in result.stderr


def test_a_plugin_adds_its_commands(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _entry("hello", "GOOD"))
    target = typer.Typer()
    target.command("core")(lambda: None)
    assert plugins.register_cli(target, plugins.load_all()) == ["hello"]
    result = CliRunner().invoke(target, ["hello"])
    assert result.exit_code == 0
    assert result.output == "hi\n"


@pytest.mark.parametrize(
    ("attribute", "message"),
    [("NOT_A_PLUGIN", "is not a spbcheck.plugins.Plugin"), ("MISSING", "MISSING")],
)
def test_a_broken_plugin_is_reported_and_skipped(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    attribute: str,
    message: str,
) -> None:
    _install(monkeypatch, _entry("broken", attribute), _entry("hello", "GOOD"))
    target = typer.Typer()
    assert plugins.register_cli(target, plugins.load_all()) == ["hello"]
    error = capsys.readouterr().err
    assert "plugin broken not loaded" in error
    assert message in error


def _message(kind: str, *metrics: Metric, seq: int | None = 0) -> Message:
    topic = f"spBv1.0/G/{kind}/N"
    return Message(topic, encode(Payload(timestamp=T, seq=seq, metrics=list(metrics))))


def _nbirth(*extra: Metric) -> Message:
    return _message(
        "NBIRTH",
        Metric("bdSeq", datatype=DataType.INT64, value=0, timestamp=T),
        Metric("Node Control/Rebirth", datatype=DataType.BOOLEAN, value=False, timestamp=T),
        Metric("Temp", alias=1, datatype=DataType.FLOAT, value=1.0, timestamp=T),
        *extra,
    )


def test_a_check_sees_births_commands_and_data(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _entry("audit", "AUDIT"))
    found = plugins.load_all()
    audit = plugins.checks(found)["audit"]()
    assert isinstance(audit, Audit)
    tracker = SessionTracker(checks=[audit])
    bad = Metric("Bad", alias=2, datatype=DataType.INT32, value=0, timestamp=T)
    birth = tracker.observe(_nbirth(bad))
    assert [(v.code, v.severity) for v in birth.violations] == [
        ("audit-bad-name", Severity.WARNING)
    ]
    write = Metric(alias=1, datatype=DataType.FLOAT, value=3.0)
    tracker.observe(_message("NCMD", write, seq=None))
    assert audit.commands == [("N", 4)]
    data = tracker.observe(
        _message("NDATA", Metric(alias=1, datatype=DataType.FLOAT, value=2.0, timestamp=T), seq=1)
    )
    record = data.to_json()
    assert record["audited"] == ["Temp"]
    assert record["topic"] == "spBv1.0/G/NDATA/N"


def test_a_tracker_without_checks_reports_no_plugin_code(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _entry("audit", "AUDIT"))
    plugins.load_all()
    bad = Metric("Bad", alias=2, datatype=DataType.INT32, value=0, timestamp=T)
    assert SessionTracker().observe(_nbirth(bad)).violations == []


@pytest.mark.parametrize(
    ("attribute", "message"),
    [
        ("SAME_CHECK", "check audit is already registered"),
        ("SAME_RESPONDER", "responder ack is already registered"),
        ("CORE_CODE", "code seq-gap is already registered"),
        ("SPARKPLUG_CODE", "plugin codes cannot"),
    ],
)
def test_a_plugin_cannot_take_a_name_or_claim_requirements(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    attribute: str,
    message: str,
) -> None:
    _install(monkeypatch, _entry("audit", "AUDIT"), _entry("ack", "ACK"), _entry("z", attribute))
    assert [plugin.name for plugin in plugins.load_all()] == ["audit", "ack"]
    assert message in capsys.readouterr().err
    assert CODES["seq-gap"].severity is Severity.ERROR
    assert "claims-x" not in CODES


def test_the_cli_turns_checks_on_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _entry("audit", "AUDIT"))
    monkeypatch.setattr(cli, "PLUGINS", plugins.load_all())
    assert [type(check) for check in cli._checks(["audit"])] == [Audit]  # pyright: ignore[reportPrivateUsage]
    assert cli._checks(None) == []  # pyright: ignore[reportPrivateUsage]
    assert len(cli._checks(["audit", "audit"])) == 1  # pyright: ignore[reportPrivateUsage]
    result = CliRunner().invoke(app, ["sniff", "--check", "nope"])
    assert result.exit_code == 2
    assert "unknown nope (audit)" in result.stderr


class Broken(Check):
    def birth(self, result: Observation, topic: Topic, payload: Payload) -> None:
        result.extra["raw"] = b"bytes are not JSON"
        result.extra["fine"] = 1
        raise RuntimeError("boom")


def test_a_failing_check_is_reported_and_the_tracker_goes_on() -> None:
    tracker = SessionTracker(checks=[Broken()])
    observation = tracker.observe(_nbirth())
    assert [v.code for v in observation.violations] == ["check-failed", "check-failed"]
    assert "Broken.birth: RuntimeError('boom')" in observation.violations[0].detail
    assert observation.extra == {"fine": 1}
    json.dumps(observation.to_json())
    assert tracker.node("G", "N").online


def _no_scenario(_path: object) -> None:
    return None


def test_node_sim_uses_a_responder_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _entry("ack", "ACK"))
    monkeypatch.setattr(cli, "PLUGINS", plugins.load_all())
    assert plugins.responders(cli.PLUGINS) == {"ack": _ack}
    result = CliRunner().invoke(app, ["node-sim", "x.yaml", "--respond", "nope"])
    assert result.exit_code == 2
    assert "unknown nope (ack)" in result.stderr
    made: list[object] = []

    class Simulator:
        def __init__(self, *_args: object, respond: object = None, **_kwargs: object) -> None:
            made.append(respond)

        def run(self) -> None: ...

        def disconnect(self) -> None: ...

    monkeypatch.setattr(cli, "NodeSimulator", Simulator)
    monkeypatch.setattr(cli, "load_scenario", _no_scenario)
    result = CliRunner().invoke(
        app, ["node-sim", "x.yaml", "--broker", "mqtt://localhost:1883", "--respond", "ack"]
    )
    assert result.exit_code == 0, result.output
    assert made == [_ack]
