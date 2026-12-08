"""spbcheck command line."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Annotated

import typer

from spbcheck import golden as golden_module
from spbcheck import plugins, probes
from spbcheck import record as record_module
from spbcheck import spec as spec_module
from spbcheck.codec import (
    ARRAY_TYPES,
    CodecError,
    DataType,
    DecodeLimits,
    Metric,
    Payload,
    Value,
    decode,
    encode,
    load_limits,
    payload_to_json,
    value_from_json,
    value_to_json,
)
from spbcheck.host import Host, Key, datatypes_of
from spbcheck.mqtt import Broker, BrokerError, load_broker
from spbcheck.node_sim import NodeSimulator
from spbcheck.scenario import load_scenario
from spbcheck.session import Check
from spbcheck.tap import Tap, client_ssl_context, server_ssl_context
from spbcheck.topic import MessageType, Topic

app = typer.Typer(help="Independent Sparkplug B 3.0 reference tools.", no_args_is_help=True)

ProfileOpt = Annotated[str | None, typer.Option(help="Profile name in brokers.toml.")]
UrlOpt = Annotated[
    str | None, typer.Option("--broker", help="mqtt://host[:port] or mqtts://host[:port].")
]
UserOpt = Annotated[str | None, typer.Option(help="MQTT username.")]
PassOpt = Annotated[
    str | None, typer.Option(help="Name of the environment variable holding the MQTT password.")
]
BrokersOpt = Annotated[
    Path | None, typer.Option(help="Broker profile file (default brokers.toml).")
]
CaOpt = Annotated[Path | None, typer.Option(help="CA certificate file (PEM) to trust for TLS.")]
CertOpt = Annotated[Path | None, typer.Option(help="Client certificate file (PEM) for mTLS.")]
KeyOpt = Annotated[Path | None, typer.Option(help="Client private key file (PEM) for mTLS.")]


def _broker(
    profile: str | None,
    url: str | None,
    username: str | None,
    password_env: str | None,
    brokers: Path | None,
    ca_file: Path | None = None,
    cert: Path | None = None,
    key: Path | None = None,
) -> Broker:
    try:
        return load_broker(
            profile,
            url,
            username,
            password_env,
            brokers,
            ca_file=str(ca_file) if ca_file is not None else None,
            cert_file=str(cert) if cert is not None else None,
            key_file=str(key) if key is not None else None,
        )
    except BrokerError as error:
        raise typer.BadParameter(str(error)) from error


@app.command("decode")
def decode_command(
    paths: Annotated[
        list[Path] | None, typer.Argument(help="Payload files, or - for stdin (default).")
    ] = None,
    limits: Annotated[
        Path | None, typer.Option(help="Reject payloads over the decode limits in this TOML file.")
    ] = None,
    jsonl: Annotated[
        bool,
        typer.Option(help='One JSON line per file: {"file", "payload"} or {"file", "error"}.'),
    ] = False,
) -> None:
    """Decode Sparkplug B payloads to JSON. Exit 1 if any payload is rejected."""
    files = paths or [Path("-")]
    bounds = _limits(limits)
    failed = False
    for path in files:
        data = sys.stdin.buffer.read() if str(path) == "-" else path.read_bytes()
        try:
            payload = decode(data, limits=bounds)
        except CodecError as error:
            failed = True
            if jsonl:
                typer.echo(json.dumps({"file": path.name, "error": str(error)}))
            else:
                typer.echo(
                    f"error: {path}: {error}" if len(files) > 1 else f"error: {error}", err=True
                )
            continue
        if jsonl:
            record = {"file": path.name, "payload": payload_to_json(payload)}
            typer.echo(json.dumps(record, ensure_ascii=False))
        else:
            typer.echo(json.dumps(payload_to_json(payload), indent=2, ensure_ascii=False))
    if failed:
        raise typer.Exit(1)


LimitsOpt = Annotated[
    Path | None,
    typer.Option(
        help="TOML file of decode limits (not Sparkplug rules): a payload over one is "
        "reported as payload-over-limit."
    ),
]


def _limits(path: Path | None) -> DecodeLimits | None:
    try:
        return load_limits(path) if path is not None else None
    except ValueError as error:
        raise typer.BadParameter(str(error), param_hint="--limits") from error


CheckOpt = Annotated[
    list[str] | None,
    typer.Option("--check", help="Turn on a plugin's check by name (repeatable)."),
]


def _checks(names: list[str] | None) -> list[Check]:
    offered = plugins.checks(PLUGINS)
    unknown = [name for name in names or [] if name not in offered]
    if unknown:
        known = ", ".join(sorted(offered)) or "none installed"
        raise typer.BadParameter(f"unknown {', '.join(unknown)} ({known})", param_hint="--check")
    return [offered[name]() for name in dict.fromkeys(names or [])]


@app.command()
def sniff(
    profile: ProfileOpt = None,
    broker: UrlOpt = None,
    username: UserOpt = None,
    password_env: PassOpt = None,
    brokers: BrokersOpt = None,
    ca_file: CaOpt = None,
    cert: CertOpt = None,
    key: KeyOpt = None,
    group: Annotated[list[str] | None, typer.Option(help="Group id filter (repeatable).")] = None,
    output: Annotated[Path | None, typer.Option(help="JSONL file (default stdout).")] = None,
    check: CheckOpt = None,
    limits: LimitsOpt = None,
) -> None:
    """Record and check every Sparkplug message without taking part."""
    connection = _broker(profile, broker, username, password_env, brokers, ca_file, cert, key)
    bounds = _limits(limits)
    active = _checks(check)
    with output.open("a", encoding="utf-8") if output else sys.stdout as sink:
        host = Host(
            connection,
            groups=tuple(group or ["+"]),
            sink=sink,
            checks=active,
            limits=bounds,
        )
        host.start()
        plugins.wait_for_signal()
        host.stop()


@app.command()
def host(
    host_id: Annotated[str, typer.Argument(help="Primary Host id used in the STATE topic.")],
    profile: ProfileOpt = None,
    broker: UrlOpt = None,
    username: UserOpt = None,
    password_env: PassOpt = None,
    brokers: BrokersOpt = None,
    ca_file: CaOpt = None,
    cert: CertOpt = None,
    key: KeyOpt = None,
    group: Annotated[list[str] | None, typer.Option(help="Group id filter (repeatable).")] = None,
    output: Annotated[Path | None, typer.Option(help="JSONL file (default stdout).")] = None,
    rebirth: Annotated[bool, typer.Option(help="Request rebirth on session errors.")] = True,
    check: CheckOpt = None,
    limits: LimitsOpt = None,
) -> None:
    """Run a Sparkplug 3.0 Primary Host that records and checks every message."""
    connection = _broker(profile, broker, username, password_env, brokers, ca_file, cert, key)
    bounds = _limits(limits)
    active = _checks(check)
    with output.open("a", encoding="utf-8") if output else sys.stdout as sink:
        runner = Host(
            connection,
            host_id,
            tuple(group or ["+"]),
            rebirth,
            sink,
            checks=active,
            limits=bounds,
        )
        runner.start()
        plugins.wait_for_signal()
        runner.stop()


@app.command("node-sim")
def node_sim(
    scenario: Annotated[Path, typer.Argument(help="Scenario YAML file.")],
    profile: ProfileOpt = None,
    broker: UrlOpt = None,
    username: UserOpt = None,
    password_env: PassOpt = None,
    brokers: BrokersOpt = None,
    ca_file: CaOpt = None,
    cert: CertOpt = None,
    key: KeyOpt = None,
    stay: Annotated[
        bool, typer.Option(help="Stay online after the steps until interrupted.")
    ] = False,
    respond: Annotated[
        str | None, typer.Option(help="A plugin's responder that adds metrics to answers.")
    ] = None,
) -> None:
    """Run a scripted Sparkplug Edge Node."""
    offered = plugins.responders(PLUGINS)
    if respond is not None and respond not in offered:
        known = ", ".join(sorted(offered)) or "none installed"
        raise typer.BadParameter(f"unknown {respond} ({known})", param_hint="--respond")
    simulator = NodeSimulator(
        _broker(profile, broker, username, password_env, brokers, ca_file, cert, key),
        load_scenario(scenario),
        log=lambda text: typer.echo(text, err=True),
        respond=offered[respond] if respond is not None else None,
    )
    simulator.run()
    if stay:
        plugins.wait_for_signal()
    simulator.disconnect()


@app.command()
def golden(
    directory: Annotated[Path, typer.Argument(help="Output directory.")] = Path("golden"),
) -> None:
    """Write the golden payload set."""
    for path in golden_module.write(directory):
        typer.echo(path)


@app.command()
def record(
    scenarios: Annotated[list[Path], typer.Argument(help="Scenario YAML files.")],
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("recordings"),
) -> None:
    """Write what each scenario publishes as <output>/<scenario>.jsonl, without a broker."""
    output.mkdir(parents=True, exist_ok=True)
    for scenario in scenarios:
        path = output / f"{scenario.stem}.jsonl"
        record_module.write(load_scenario(scenario), path)
        typer.echo(path)


@app.command()
def tap(
    upstream: Annotated[str, typer.Argument(help="Broker to forward to, host:port.")],
    port: Annotated[int, typer.Option(help="Local port to listen on.")] = 18830,
    listen: Annotated[str, typer.Option(help="Local address to listen on.")] = "127.0.0.1",
    output: Annotated[Path | None, typer.Option(help="JSONL file (default stdout).")] = None,
    tls_cert: Annotated[
        Path | None, typer.Option(help="Server certificate (PEM) to terminate client TLS.")
    ] = None,
    tls_key: Annotated[
        Path | None, typer.Option(help="Server private key (PEM) to terminate client TLS.")
    ] = None,
    tls_client_ca: Annotated[
        Path | None, typer.Option(help="CA certificate (PEM) requiring mTLS client certs.")
    ] = None,
    upstream_tls: Annotated[
        bool, typer.Option(help="Connect to the upstream broker over TLS.")
    ] = False,
    upstream_ca: Annotated[
        Path | None, typer.Option(help="CA certificate (PEM) for the upstream TLS broker.")
    ] = None,
    upstream_cert: Annotated[
        Path | None, typer.Option(help="Client certificate (PEM) for upstream mTLS.")
    ] = None,
    upstream_key: Annotated[
        Path | None, typer.Option(help="Client private key (PEM) for upstream mTLS.")
    ] = None,
    upstream_host: Annotated[
        str | None, typer.Option(help="Hostname for upstream TLS SNI and verification.")
    ] = None,
) -> None:
    """Proxy MQTT to a broker and report connection-level violations (Will, CONNECT, order)."""
    host, _, upstream_port = upstream.rpartition(":")
    if not host or not upstream_port.isdigit():
        raise typer.BadParameter("upstream must be host:port")
    if bool(tls_cert) != bool(tls_key):
        raise typer.BadParameter("--tls-cert and --tls-key must be set together")
    if tls_client_ca is not None and tls_cert is None:
        raise typer.BadParameter("--tls-client-ca requires --tls-cert and --tls-key")
    if bool(upstream_cert) != bool(upstream_key):
        raise typer.BadParameter("--upstream-cert and --upstream-key must be set together")
    use_upstream_tls = upstream_tls or upstream_ca is not None or upstream_cert is not None
    if upstream_host is not None and not use_upstream_tls:
        raise typer.BadParameter(
            "--upstream-host requires --upstream-tls, --upstream-ca or --upstream-cert"
        )
    server_ssl = (
        server_ssl_context(tls_cert, tls_key, tls_client_ca)
        if tls_cert is not None and tls_key is not None
        else None
    )
    upstream_ssl = (
        client_ssl_context(upstream_ca, upstream_cert, upstream_key) if use_upstream_tls else None
    )
    with output.open("a", encoding="utf-8") if output else sys.stdout as sink:
        proxy = Tap(
            host,
            int(upstream_port),
            listen,
            port,
            sink=sink,
            server_ssl=server_ssl,
            upstream_ssl=upstream_ssl,
            upstream_hostname=upstream_host,
        )
        proxy.start()
        typer.echo(f"tap on {listen}:{proxy.port} -> {upstream}", err=True)
        plugins.wait_for_signal()
        proxy.stop()


probe_app = typer.Typer(
    help="Send a stimulus to a running Edge Node or Host and judge its reaction.",
    no_args_is_help=True,
)
app.add_typer(probe_app, name="probe")


_INTEGER_TYPES = frozenset(
    {
        DataType.INT8,
        DataType.INT16,
        DataType.INT32,
        DataType.INT64,
        DataType.UINT8,
        DataType.UINT16,
        DataType.UINT32,
        DataType.UINT64,
        DataType.DATETIME,
    }
)


def parse_metric(spec: str) -> tuple[Key, DataType, Value]:
    """`KEY:TYPE=VALUE`: KEY is an alias (digits) or a name, TYPE a datatype name."""
    left, equals, text = spec.partition("=")
    key, colon, type_name = left.rpartition(":")
    if not equals or not colon or not key:
        raise typer.BadParameter(f"{spec!r} is not KEY:TYPE=VALUE")
    try:
        datatype = DataType[type_name.upper()]
    except KeyError as error:
        raise typer.BadParameter(f"unknown datatype {type_name!r}") from error
    try:
        if datatype in _INTEGER_TYPES:
            value: Value = int(text)
        elif datatype in (DataType.FLOAT, DataType.DOUBLE):
            value = float(text)
        elif datatype is DataType.BOOLEAN:
            if text not in ("true", "false"):
                raise ValueError(text)
            value = text == "true"
        elif datatype in (DataType.STRING, DataType.TEXT, DataType.UUID):
            value = text
        elif datatype in ARRAY_TYPES:
            # A JSON list: `[1,2]`, `[true,false]`, `["a"]`, NaN as {"float": "nan"}.
            value = value_from_json(json.loads(text))
            if not isinstance(value, list):
                raise ValueError(text)
        else:
            raise typer.BadParameter(f"{datatype.name} values can't be written from the CLI")
    except ValueError as error:
        raise typer.BadParameter(f"{text!r} is not a {datatype.name} value") from error
    return (int(key) if key.isdigit() else key), datatype, value


@app.command()
def write(
    group: Annotated[str, typer.Argument(help="Group id of the Edge Node.")],
    node: Annotated[str, typer.Argument(help="Edge Node id.")],
    metric: Annotated[
        list[str] | None,
        typer.Option(
            help="KEY:TYPE=VALUE, repeatable; KEY is an alias (digits) or a name. --wait matches "
            "the answer by that key: give the alias for a node that publishes aliases."
        ),
    ] = None,
    device: Annotated[str | None, typer.Option(help="Write a device's metrics (DCMD).")] = None,
    wait: Annotated[
        float, typer.Option(help="Seconds to wait for the DATA carrying the values; 0: none.")
    ] = 0.0,
    datatypes: Annotated[
        bool, typer.Option(help="Put the datatypes on the wire (Sparkplug says SHOULD NOT).")
    ] = False,
    timestamp: Annotated[bool, typer.Option(help="Send timestamps (Sparkplug: MUST).")] = True,
    seq: Annotated[int | None, typer.Option(help="Send this seq (Sparkplug: MUST NOT).")] = None,
    retain: Annotated[bool, typer.Option(help="Publish retained (Sparkplug: MUST NOT).")] = False,
    raw: Annotated[
        str | None, typer.Option(help="Send these hex bytes instead of the encoded payload.")
    ] = None,
    copies: Annotated[
        int,
        typer.Option(
            min=1, help="Publish the same payload this many times, as a redelivering broker."
        ),
    ] = 1,
    profile: ProfileOpt = None,
    broker: UrlOpt = None,
    username: UserOpt = None,
    password_env: PassOpt = None,
    brokers: BrokersOpt = None,
    ca_file: CaOpt = None,
    cert: CertOpt = None,
    key: KeyOpt = None,
) -> None:
    """Send an NCMD or DCMD write, and optionally wait for the DATA that answers it.

    A fresh connection has seen no birth, so each metric names its datatype and is sent
    the way it is given: by alias or by name. Prints the command and the DATA messages that
    carried the written values (one or several) as JSON.
    Exits 1 when no DATA carried the written values in time.
    """
    specs = [parse_metric(item) for item in metric or []]
    if not specs and raw is None:
        raise typer.BadParameter("give at least one --metric, or --raw")
    try:  # bad input is a usage error (exit 2), checked before connecting
        data = bytes.fromhex(raw) if raw is not None else b""
        for _, datatype, value in specs:
            encode(Payload(metrics=[Metric(name="m", datatype=datatype, value=value)]))
    except ValueError as error:
        raise typer.BadParameter(str(error)) from error
    target = _broker(profile, broker, username, password_env, brokers, ca_file, cert, key)
    sniffer = Host(target, groups=(group,))
    sniffer.start()
    try:
        if raw is not None:
            topic = Topic(
                MessageType.NCMD if device is None else MessageType.DCMD,
                group=group,
                node=node,
                device=device,
            )
            for _ in range(copies):
                sniffer.send(str(topic), data, retain=retain)
            typer.echo(json.dumps({"topic": str(topic), "raw": raw}))
            return
        command = sniffer.write(
            group,
            node,
            {key: value for key, _, value in specs},
            device,
            datatypes={key: datatype for key, datatype, _ in specs},
            datatypes_on_wire=datatypes,
            timestamp=timestamp,
            seq=seq,
            retain=retain,
            copies=copies,
        )
        written = [
            {
                "name": t.name,
                "alias": t.alias,
                "datatype": t.datatype.name,
                "value": value_to_json(t.value),
            }
            for t in command.targets
        ]
        record: dict[str, object] = {"topic": str(command.topic), "written": written}
        if wait > 0:
            try:
                answers = sniffer.wait_for_result(command, wait)
            except TimeoutError:
                typer.echo(json.dumps(record))
                typer.echo(
                    "error: no DATA carried the written values (they are matched by the key "
                    "given: a node that publishes aliases needs the alias)",
                    err=True,
                )
                raise typer.Exit(1) from None
            # This connection saw no birth: read the answers with the written metrics' types.
            types = datatypes_of(command.targets)
            record["data"] = [
                {
                    "topic": answer.message.topic,
                    "payload": payload_to_json(decode(answer.message.payload, types, untyped=True)),
                }
                for answer in answers
            ]
        typer.echo(json.dumps(record))
    finally:
        sniffer.stop()


def _report(result: probes.ProbeResult) -> None:
    typer.echo(
        json.dumps(
            {
                "probe": result.probe,
                "ok": result.ok,
                "violations": [{"code": c, "detail": d} for c, d in result.violations],
                "notes": result.notes,
            }
        )
    )
    if not result.ok:
        raise typer.Exit(1)


@probe_app.command("rebirth")
def probe_rebirth_command(
    group: Annotated[str, typer.Argument(help="Group id of the Edge Node.")],
    node: Annotated[str, typer.Argument(help="Edge Node id.")],
    device: Annotated[list[str] | None, typer.Option(help="Device that must re-birth.")] = None,
    timeout: Annotated[float, typer.Option(help="Seconds to wait for each birth.")] = 15.0,
    profile: ProfileOpt = None,
    broker: UrlOpt = None,
    username: UserOpt = None,
    password_env: PassOpt = None,
    brokers: BrokersOpt = None,
    ca_file: CaOpt = None,
    cert: CertOpt = None,
    key: KeyOpt = None,
) -> None:
    """Request a rebirth from an online Edge Node and check NBIRTH and every DBIRTH."""
    target = _broker(profile, broker, username, password_env, brokers, ca_file, cert, key)
    _report(probes.probe_rebirth(target, group, node, tuple(device or ()), timeout))


@probe_app.command("host-state")
def probe_host_state_command(
    host_id: Annotated[str, typer.Argument(help="Sparkplug host id of the running Host.")],
    profile: ProfileOpt = None,
    broker: UrlOpt = None,
    username: UserOpt = None,
    password_env: PassOpt = None,
    brokers: BrokersOpt = None,
    ca_file: CaOpt = None,
    cert: CertOpt = None,
    key: KeyOpt = None,
) -> None:
    """Publish an offline STATE on the Host's id and check that it republishes online."""
    target = _broker(profile, broker, username, password_env, brokers, ca_file, cert, key)
    _report(probes.probe_host_state_republish(target, host_id))


@probe_app.command("seq-gap")
def probe_seq_gap_command(
    group: Annotated[str, typer.Argument(help="Group id the Host follows.")],
    reorder_timeout: Annotated[
        float, typer.Option(help="The Host's configured Reorder Timeout in seconds.")
    ],
    profile: ProfileOpt = None,
    broker: UrlOpt = None,
    username: UserOpt = None,
    password_env: PassOpt = None,
    brokers: BrokersOpt = None,
    ca_file: CaOpt = None,
    cert: CertOpt = None,
    key: KeyOpt = None,
) -> None:
    """Send seq gaps from two scripted nodes and check the Host's Reorder Timeout handling."""
    target = _broker(profile, broker, username, password_env, brokers, ca_file, cert, key)
    _report(probes.probe_host_seq_gap(target, group, reorder_timeout))


def _checkout_only() -> None:
    if not spec_module.in_checkout():
        typer.echo(
            "error: this command maintains a spbcheck checkout; run it there after `make sync`",
            err=True,
        )
        raise typer.Exit(1)


@app.command("spec-ids")
def spec_ids(
    checkout: Annotated[
        Path,
        typer.Argument(help="Checkout of eclipse-sparkplug/sparkplug at the pinned tag."),
    ],
) -> None:
    """Extract the Sparkplug 3.0 requirements into spec/sparkplug-3.0.0-requirements.json."""
    _checkout_only()
    requirements = spec_module.extract(checkout)
    spec_module.write_requirements(requirements)
    typer.echo(f"{len(requirements)} requirements -> {spec_module.REQUIREMENTS}")


@app.command()
def coverage(
    check: Annotated[
        bool, typer.Option(help="Fail if COVERAGE.md is out of date instead of writing it.")
    ] = False,
) -> None:
    """Regenerate COVERAGE.md from the requirements, the violation codes and coverage.yaml."""
    _checkout_only()
    try:
        text = spec_module.generate()
    except spec_module.CoverageError as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(1) from error
    if check:
        if spec_module.COVERAGE_MD.read_text(encoding="utf-8") != text:
            typer.echo("COVERAGE.md is out of date: run `uv run spbcheck coverage`", err=True)
            raise typer.Exit(1)
        return
    spec_module.COVERAGE_MD.write_text(text, encoding="utf-8")
    typer.echo(spec_module.COVERAGE_MD)


#: The installed plugins, loaded once.
PLUGINS = plugins.load_all()
plugins.register_cli(app, PLUGINS)
