import filecmp
import hashlib
import json
import tomllib
from pathlib import Path

import pytest
from typer.testing import CliRunner

from spbcheck.cli import app
from spbcheck.mqtt import BrokerError, load_broker

ROOT = Path(__file__).parents[1]
runner = CliRunner()

# Hash of tahu/sparkplug_b/sparkplug_b.proto at the tahu sha in pins.toml.
PROTO_SHA256 = "4432c5c483b7fb9732d0594c98a2e97dca5e517e39c5374a8b918d837f0b4a19"


def test_proto_matches_the_pinned_tahu_file() -> None:
    data = (ROOT / "src/spbcheck/proto/sparkplug_b.proto").read_bytes()
    assert hashlib.sha256(data).hexdigest() == PROTO_SHA256


def test_committed_golden_set_is_current(tmp_path: Path) -> None:
    result = runner.invoke(app, ["golden", str(tmp_path)])
    assert result.exit_code == 0

    def files(root: Path) -> list[str]:
        return sorted(str(p.relative_to(root)) for p in root.rglob("*") if p.is_file())

    expected = files(tmp_path)
    assert files(ROOT / "golden") == expected
    match, mismatch, errors = filecmp.cmpfiles(tmp_path, ROOT / "golden", expected, shallow=False)
    assert (mismatch, errors) == ([], [])
    assert len(match) == len(expected)


def test_decode_prints_the_golden_json() -> None:
    result = runner.invoke(app, ["decode", str(ROOT / "golden/nbirth.bin")])
    assert result.exit_code == 0
    expected = json.loads((ROOT / "golden/nbirth.json").read_text(encoding="utf-8"))
    assert json.loads(result.stdout) == expected


def test_decode_reads_stdin_and_reports_errors() -> None:
    result = runner.invoke(app, ["decode", "-"], input=b"\xff\xff\xff\xff")
    assert result.exit_code == 1
    assert "error:" in result.stderr


def test_broker_profiles(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    profiles = tmp_path / "brokers.toml"
    profiles.write_text(
        '[dev]\nurl = "mqtts://broker.example:8883"\nusername = "u"\npassword = "p"\n',
        encoding="utf-8",
    )
    broker = load_broker("dev", profiles_file=profiles)
    assert (broker.host, broker.port, broker.tls, broker.username) == (
        "broker.example",
        8883,
        True,
        "u",
    )
    monkeypatch.setenv("OTHER_PASSWORD", "q")
    override = load_broker(
        "dev", username="v", password_env="OTHER_PASSWORD", profiles_file=profiles
    )
    assert (override.username, override.password) == ("v", "q")
    assert load_broker(url="mqtt://h").port == 1883
    with pytest.raises(BrokerError):
        load_broker("missing", profiles_file=profiles)
    with pytest.raises(BrokerError):
        load_broker("dev", profiles_file=tmp_path / "absent.toml")
    with pytest.raises(BrokerError):
        load_broker(password_env="SPBCHECK_UNSET_VARIABLE")
    profiles.write_text('[bad]\nurl = "mqtt://h"\ntypo = 1\n', encoding="utf-8")
    with pytest.raises(BrokerError):
        load_broker("bad", profiles_file=profiles)
    with pytest.raises(BrokerError):
        _ = load_broker(url="http://h").tls
    tls_broker = load_broker(
        url="mqtts://h:8883", ca_file="/ca.pem", cert_file="/c.pem", key_file="/k.pem"
    )
    assert (tls_broker.ca_file, tls_broker.cert_file, tls_broker.key_file) == (
        "/ca.pem",
        "/c.pem",
        "/k.pem",
    )
    with pytest.raises(BrokerError, match="cert_file and key_file"):
        load_broker(url="mqtts://h:8883", cert_file="/c.pem")
    with pytest.raises(BrokerError, match="cert_file and key_file"):
        load_broker(url="mqtts://h:8883", key_file="/k.pem")


def test_tap_cli_rejects_incomplete_tls_options(tmp_path: Path) -> None:
    cert = str(tmp_path / "c.pem")
    assert runner.invoke(app, ["tap", "127.0.0.1:1883", "--tls-cert", cert]).exit_code == 2
    assert runner.invoke(app, ["tap", "127.0.0.1:1883", "--tls-client-ca", cert]).exit_code == 2
    assert runner.invoke(app, ["tap", "127.0.0.1:1883", "--upstream-cert", cert]).exit_code == 2
    assert (
        runner.invoke(app, ["tap", "127.0.0.1:1883", "--upstream-host", "broker.local"]).exit_code
        == 2
    )


def test_example_profile_file_has_no_secrets() -> None:
    with (ROOT / "brokers.example.toml").open("rb") as handle:
        profiles = tomllib.load(handle)
    assert all(
        not profile.get("password") and not profile.get("username") for profile in profiles.values()
    )


def test_tahu_harness_pins_the_tahu_version() -> None:
    with (ROOT / "pins.toml").open("rb") as handle:
        ref = tomllib.load(handle)["tahu"]["ref"]
    pom = (ROOT / "interop/tahu-java/pom.xml").read_text(encoding="utf-8")
    assert f"<tahu.version>{ref.removeprefix('v')}</tahu.version>" in pom


def test_decode_many_files_as_json_lines() -> None:
    files = [ROOT / "golden/nbirth.bin", ROOT / "golden/invalid_garbage.bin"]
    result = runner.invoke(app, ["decode", "--jsonl", *map(str, files)])
    assert result.exit_code == 1
    first, second = (json.loads(line) for line in result.stdout.splitlines())
    assert first["file"] == "nbirth.bin"
    assert first["payload"] == json.loads((ROOT / "golden/nbirth.json").read_text())
    assert second["file"] == "invalid_garbage.bin"
    assert "error" in second


def test_decode_with_limits_follows_the_manifest() -> None:
    manifest = json.loads((ROOT / "golden/limits/limits.json").read_text())
    files = sorted((ROOT / "golden/limits").glob("*.bin"))
    limits = str(ROOT / "golden/limits/limits.toml")
    result = runner.invoke(app, ["decode", "--jsonl", "--limits", limits, *map(str, files)])
    verdicts = {r["file"]: "payload" in r for r in map(json.loads, result.stdout.splitlines())}
    assert verdicts == {name: case["accepted"] for name, case in manifest["cases"].items()}
    over = str(ROOT / "golden/limits/frame_over.bin")
    assert runner.invoke(app, ["decode", over]).exit_code == 0  # no limits by default
    plain = runner.invoke(app, ["decode", over, "--limits", limits])
    assert plain.exit_code == 1
    assert "limit" in plain.stderr


def test_a_bad_limits_file_is_a_usage_error(tmp_path: Path) -> None:
    path = tmp_path / "limits.toml"
    path.write_text("frame = 10\n")
    result = runner.invoke(app, ["decode", "--limits", str(path)], input=b"")
    assert result.exit_code == 2
    assert "missing metrics" in result.stderr
