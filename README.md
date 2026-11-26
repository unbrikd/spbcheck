# spbcheck

spbcheck checks that MQTT clients follow Sparkplug B 3.0. It plays the other side of the conversation (a Primary Host, an Edge Node, a proxy) and reports every rule a client breaks as a stable violation code, linked to the spec requirement it checks.

It is independent of the implementations it judges: it shares only `sparkplug_b.proto` with Eclipse Tahu, and it is cross-checked against Tahu Java.

## Install

You need [uv](https://docs.astral.sh/uv/) and Python 3.12 or later. The broker tests and the Tahu cross-check need Docker.

```sh
make sync
uv run spbcheck --help
```

## Commands

| Command | What it does |
| --- | --- |
| `host` | Runs a Primary Host and checks every message it receives. |
| `sniff` | Records and checks every Sparkplug message. Sends nothing. |
| `tap` | MQTT proxy that checks a client's own packets (CONNECT, Will, SUBSCRIBE, DISCONNECT). |
| `node-sim` | Runs an Edge Node from a YAML scenario, with optional faults. |
| `probe` | Sends a stimulus to a running node or Host and judges its reaction. |
| `write` | Sends one NCMD or DCMD and waits for the answer. |
| `decode` | Decodes payload files to JSON. |
| `record` | Plays scenarios offline and writes what a Host would receive. |
| `golden` | Writes the golden payload set. |
| `coverage` | Regenerates `COVERAGE.md` (in a checkout). |

Plugins add more commands. [spbcheck-edgex](docs/edgex-device.md) adds `edgex-device`, which emulates one EdgeX device.

## Docs

- [Host, sniffer and writes](docs/host.md)
- [MQTT tap](docs/tap.md)
- [Edge Node simulator](docs/node-sim.md) and [faults](docs/faults.md)
- [Behaviour probes](docs/probes.md)
- [Checks, codes and coverage](docs/checks.md)
- [Golden payloads](docs/golden.md)
- [Brokers](docs/brokers.md)
- [Plugins](docs/plugins.md) and the [EdgeX device](docs/edgex-device.md) plugin
- [Cross-check with Eclipse Tahu](docs/tahu.md)
- [Development](docs/development.md)

## License

EPL-2.0
