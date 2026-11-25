# Faults

A scenario can break rules on purpose, so you can check that a Host rejects the fault.

## Options

- `births: false`: connect without births.
- On a `data` step: `retain: true`, `timestamps: false`, `datatypes: {metric: Int32}` (not the birth's datatype), `aliases: {metric: 99}` (not the birth's alias).

## Fault steps

| Step | Effect |
| --- | --- |
| `seq_skip` | Skips one seq number. |
| `nbirth` | NBIRTH alone, without DBIRTHs. `bdseq: N` sends another bdSeq than the Will's. |
| `ndeath` | NDEATH, keeping the connection. `bdseq: N` sends another bdSeq. |
| `raw` | Publishes `payload` as is on a `type` topic. Bytes as `{base64: ...}` or `{file: path}`. Optional `qos`, `retain`. |

## Fault scenarios

Each `scenarios/faults-*.yaml` breaks one rule. `tests/test_faults.py` checks the codes the spbcheck Host reports.

| Scenario | Fault | Host reports |
| --- | --- | --- |
| `faults-seq-gap` | seq number skipped | `seq-gap`, rebirth |
| `faults-bdseq-will` | NBIRTH bdSeq differs from the Will's | `ndeath-stale` (tap: `nbirth-bdseq-will-mismatch`) |
| `faults-ndeath-stale` | NDEATH with an old bdSeq | `ndeath-stale` |
| `faults-ndata-before-nbirth` | NDATA before NBIRTH | `data-node-offline`, rebirth |
| `faults-ddata-before-dbirth` | DDATA before DBIRTH | `data-device-offline`, rebirth |
| `faults-alias-duplicate` | two metrics share an alias | `alias-duplicate` |
| `faults-alias-unknown` | DDATA with an undeclared alias | `metric-unknown`, rebirth |
| `faults-datatype-change` | DDATA with another datatype | `metric-datatype-mismatch` |
| `faults-timestamps` | DDATA without timestamps | `timestamp-missing`, `metric-timestamp-missing` |
| `faults-retained` | retained DDATA | `retained` |
| `faults-malformed` | DDATA that is not protobuf | `payload-invalid`, rebirth |
| `faults-oversized` | 257-byte metric name | `payload-over-limit` (warning), with `--limits golden/limits/limits.toml` |
