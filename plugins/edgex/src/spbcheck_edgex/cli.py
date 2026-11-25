"""The `spbcheck edgex-device` command."""

from __future__ import annotations

import contextlib
import sys
from pathlib import Path
from typing import Annotated

import typer

from spbcheck.mqtt import Broker, BrokerError
from spbcheck.plugins import wait_for_signal
from spbcheck_edgex.device import EdgexDevice, EdgexError, parse_resource


def edgex_device(
    service: Annotated[str, typer.Option(help="Device service name to register.")],
    profile: Annotated[str, typer.Option(help="Device profile name to register.")],
    device: Annotated[str, typer.Option(help="Device name to register.")],
    resource: Annotated[
        list[str], typer.Option(help="NAME:TYPE[:RW]=VALUE, repeatable, e.g. Setpoint:Int32:RW=0.")
    ],
    metadata: Annotated[str, typer.Option(help="Core Metadata base URL, e.g. http://h:59881.")],
    bus: Annotated[str, typer.Option(help="EdgeX message bus, mqtt://host:port.")],
    port: Annotated[int, typer.Option(help="Local port to serve the device API on.")] = 0,
    advertise: Annotated[
        str | None, typer.Option(help="Address Core Command calls (default the local one).")
    ] = None,
    put_delay_ms: Annotated[int, typer.Option(help="Hold every write back this long.")] = 0,
    put_delay_only: Annotated[
        list[str] | None,
        typer.Option(help="Hold back only this resource's writes (repeatable; default: all)."),
    ] = None,
    output: Annotated[Path | None, typer.Option(help="JSONL records (default stdout).")] = None,
) -> None:
    """Emulate one EdgeX device: register it, answer Core Command, publish its readings."""
    try:
        resources = [parse_resource(spec) for spec in resource]
    except ValueError as error:
        raise typer.BadParameter(str(error)) from error
    records = output.open("a", encoding="utf-8") if output else contextlib.nullcontext(sys.stdout)
    with records as sink:
        emulated = EdgexDevice(
            service=service,
            profile=profile,
            device=device,
            resources=resources,
            metadata=metadata,
            bus=Broker(bus),
            port=port,
            advertise=advertise,
            put_delay_ms=put_delay_ms,
            put_delay_only=frozenset(put_delay_only or ()),
            sink=sink,
        )
        try:
            emulated.start()
        except (EdgexError, BrokerError) as error:
            typer.echo(f"error: {error}", err=True)
            emulated.stop()
            raise typer.Exit(1) from error
        typer.echo(
            f"{device} serves on 127.0.0.1:{emulated.port}, as {emulated.advertise}", err=True
        )
        wait_for_signal()
        emulated.stop()
