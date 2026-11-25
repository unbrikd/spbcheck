"""spbcheck-edgex: emulate an EdgeX device, to test an EdgeX service that speaks Sparkplug."""

from __future__ import annotations

import typer

from spbcheck.plugins import Plugin


def _register_cli(app: typer.Typer) -> None:
    from spbcheck_edgex.cli import edgex_device

    app.command("edgex-device")(edgex_device)


plugin = Plugin(name="edgex", register_cli=_register_cli)
