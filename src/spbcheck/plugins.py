"""Plugins: extra commands, checks and responders that live in their own packages.

A plugin package declares an entry point in the `spbcheck.plugins` group that points to a
`Plugin`. spbcheck loads every installed plugin when its CLI starts. A plugin that fails
to load is reported on stderr and skipped, so the core keeps working.
"""

from __future__ import annotations

import signal
import sys
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from importlib.metadata import EntryPoint, entry_points

import typer

from spbcheck import codes
from spbcheck.codes import CodeSpec
from spbcheck.node_sim import Responder
from spbcheck.session import Check

__all__ = [
    "GROUP",
    "Check",
    "CodeSpec",
    "Plugin",
    "Responder",
    "checks",
    "load_all",
    "register_cli",
    "responders",
    "wait_for_signal",
]

GROUP = "spbcheck.plugins"


@dataclass(frozen=True)
class Plugin:
    """What a plugin adds to spbcheck."""

    name: str
    #: Adds the plugin's commands to the `spbcheck` CLI.
    register_cli: Callable[[typer.Typer], None] | None = None
    #: Checks that `host --check NAME` and `sniff --check NAME` turn on: each name makes a
    #: fresh `Check` for one tracker.
    checks: Mapping[str, Callable[[], Check]] = field(
        default_factory=dict[str, Callable[[], Check]]
    )
    #: The violation codes its checks report.
    codes: Mapping[str, CodeSpec] = field(default_factory=dict[str, CodeSpec])
    #: Responders that `node-sim --respond NAME` uses to add metrics to its answers.
    responders: Mapping[str, Responder] = field(default_factory=dict[str, Responder])


def wait_for_signal() -> None:
    """Block until SIGINT or SIGTERM. Commands that run until stopped use it."""
    stop = threading.Event()

    def handle(_signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGINT, handle)
    signal.signal(signal.SIGTERM, handle)
    stop.wait()


def installed() -> list[EntryPoint]:
    return sorted(entry_points(group=GROUP), key=lambda entry: entry.name)


def load(entry: EntryPoint) -> Plugin:
    plugin = entry.load()
    if not isinstance(plugin, Plugin):
        raise TypeError(f"{entry.value} is not a spbcheck.plugins.Plugin")
    return plugin


def _skip(name: str, error: Exception) -> None:
    print(f"spbcheck: plugin {name} not loaded: {error}", file=sys.stderr)


def load_all() -> list[Plugin]:
    """Load every installed plugin and register its codes. A plugin whose code, check or
    responder name is already taken is reported and skipped."""
    found: list[Plugin] = []
    for entry in installed():
        try:
            plugin = load(entry)
            for kind, names in (("check", checks(found)), ("responder", responders(found))):
                if clash := sorted(set(names) & set(getattr(plugin, f"{kind}s"))):
                    raise ValueError(f"{kind} {', '.join(clash)} is already registered")
            codes.register(dict(plugin.codes))
        except Exception as error:
            _skip(entry.name, error)
            continue
        found.append(plugin)
    return found


def register_cli(app: typer.Typer, found: list[Plugin]) -> list[str]:
    """Add the commands of each plugin in `found` (from `load_all`) to `app`; returns the
    names of the plugins whose commands were added or that have none."""
    added: list[str] = []
    for plugin in found:
        try:
            if plugin.register_cli is not None:
                plugin.register_cli(app)
        except Exception as error:
            _skip(plugin.name, error)
            continue
        added.append(plugin.name)
    return added


def checks(found: list[Plugin]) -> dict[str, Callable[[], Check]]:
    """Every check the plugins offer, by name."""
    return {name: make for plugin in found for name, make in plugin.checks.items()}


def responders(found: list[Plugin]) -> dict[str, Responder]:
    """Every responder the plugins offer, by name."""
    return {name: respond for plugin in found for name, respond in plugin.responders.items()}
