# Plugins

A plugin adds commands or checks to `spbcheck` from its own package. The core stays Sparkplug only.

## Write one

1. Create a package that depends on `spbcheck`.
2. Make a `Plugin` with a name and a function that adds your commands:

   ```python
   import typer
   from spbcheck.plugins import Plugin


   def register_cli(app: typer.Typer) -> None:
       app.command("hello")(hello)


   plugin = Plugin(name="hello", register_cli=register_cli)
   ```

3. Declare it in the package's `pyproject.toml`:

   ```toml
   [project.entry-points."spbcheck.plugins"]
   hello = "my_package:plugin"
   ```

Install the package next to spbcheck, and `spbcheck hello` works.

## Add a check

A check tests a contract of your product on top of Sparkplug. `host --check NAME` and `sniff --check NAME` run it on every message.

```python
from spbcheck.codes import CodeSpec, Severity
from spbcheck.plugins import Check, Plugin
from spbcheck.session import Violation


class NoBad(Check):
    def birth(self, result, topic, payload):
        if any(metric.name == "Bad" for metric in payload.metrics):
            result.violations.append(Violation("no-bad-name", str(topic.message_type)))


plugin = Plugin(
    name="no-bad",
    checks={"no-bad": NoBad},
    codes={"no-bad-name": CodeSpec(Severity.ERROR, "A metric is named Bad.", ())},
)
```

- Hooks: `birth`, `command` (before the Host checks a command's metrics), and `data_metric` (each NDATA or DDATA metric that its birth declares, with the birth's name). Override the ones you need.
- Each `--check` makes a fresh check object. Keep per-node state in it, keyed by `topic.node_key`.
- Register every code you report. A plugin code cannot take a core code or name a Sparkplug requirement.
- `result.extra` adds keys to the message's JSON record. The Host's own keys win a clash.
- A check that raises, or adds a value JSON cannot hold, is reported as `check-failed` (a warning) on that message. The Host goes on.

A plugin that fails to load is reported on stderr and skipped. The other commands keep working.

`spbcheck.plugins.wait_for_signal()` blocks until Ctrl-C or SIGTERM, for commands that run until stopped. Import from `spbcheck.plugins`, never from `spbcheck.cli`: the CLI loads the plugins, so importing it from a plugin is circular.

Do not reuse a core command name: the plugin's command would replace it.

## Add a responder

A responder adds metrics to the node simulator's answer to a write. `node-sim --respond NAME` uses it.

```python
from spbcheck.plugins import Plugin


def ack(write):
    if write.refusal or "Ack" not in write.declared:
        return {}
    return {"Ack": f"{write.name}={write.value}"}


plugin = Plugin(name="ack", responders={"ack": ack})
```

A `Write` has the device, the metric `name`, the `value` the node now reports, the `refusal` (or `""`), the answer `time`, and the metrics the node or device `declared`. Returning nothing for a refused write leaves it unanswered. A metric the node or device does not declare, a value that does not fit its datatype, or a responder that raises is logged and left out of the answer.

## In this repo

`plugins/<name>/` holds the plugins kept here. They are members of the uv workspace, so `make sync` installs them and `make check` lints and tests them with the core. Add a new plugin's module to `[tool.coverage.run] source` and its `tests` folder to pyright's `executionEnvironments` in `pyproject.toml`.

- [`spbcheck-edgex`](edgex-device.md): emulates an EdgeX device.
