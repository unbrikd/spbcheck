# Development

## Checks

```sh
make check      # format check, ruff, strict pyright, tests with coverage >= 85%
make interop    # cross-check with Eclipse Tahu Java
make help       # every target
```

CI runs `check` and `interop` on every PR.

Broker tests start a pinned `eclipse-mosquitto:2.0.22` container. To use a running broker instead, set `SPBCHECK_TEST_BROKER=mqtt://host:port`. Without Docker they are skipped locally.

The Tahu cross-check is in [tahu.md](tahu.md).

## Code map

| File | Role |
| --- | --- |
| `codec.py`, `topic.py` | Payloads and topics. Strict: reject on any error. |
| `session.py` | Pure session checks: message in, violations out. |
| `connection.py`, `tap.py` | Connection-level checks and the MQTT proxy. |
| `host.py` | Host and sniffer. |
| `node_sim.py`, `scenario.py` | Edge Node simulator and scenarios. |
| `probes.py` | Behaviour probes. |
| `codes.py` | Every violation code, its severity and requirements. |
| `golden.py` | Golden payload generator. |
| `spec.py` | Requirement list and `COVERAGE.md`. |
| `plugins.py` | Loads plugins. |
| `plugins/edgex/` | The `spbcheck-edgex` plugin package. |

## Adding a check

1. Read the exact `tck-id-…` text in `spec/`.
2. Add golden payloads for any new payload form, and regenerate them.
3. Add the rule in `session.py` (or `connection.py`) with a new code, and register it in `codes.py`.
4. For a fault, add `scenarios/faults-<fault>.yaml` and its codes in `tests/test_faults.py`.
5. For a reaction, add a probe that a correct client passes and a broken one fails.
6. Add unit tests for the code, positive and negative.
7. Cross-check with Tahu. Record any disagreement in [tahu.md](tahu.md), with a pinning test.
8. Update `coverage.yaml` and run `uv run spbcheck coverage`.

## Protobuf bindings

Only when `pins.toml` moves Tahu:

```sh
cp <tahu at the pinned sha>/sparkplug_b/sparkplug_b.proto src/spbcheck/proto/
cd src/spbcheck/proto && uv run python -m grpc_tools.protoc -I. --python_out=. --mypy_out=. sparkplug_b.proto
```

Then update `PROTO_SHA256` in `tests/test_cli.py`.
