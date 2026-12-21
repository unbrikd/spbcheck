# Cross-check with Eclipse Tahu

spbcheck is checked against the released Eclipse Tahu Java libraries, at the version in `pins.toml`. Tahu runs against spbcheck in both directions, through a private Mosquitto:
- Tahu decodes the golden payloads, and spbcheck decodes what Tahu encodes.
- A Tahu Edge Node runs against the spbcheck Host and tap.
- The spbcheck node simulator runs against a Tahu Host.
- Tahu's Edge Node and Host run through every probe.

## Run it

```sh
make interop
```

It needs Docker. Maven downloads the Tahu jars once into `~/.m2`.

Each Tahu Edge Node or Host prints `connect` when it reaches the broker. The tests start timing Tahu only after that, and allow up to `START_TIMEOUT` (120 s) for the container to start. At the end, the run prints how long the containers took to start.

## Where they agree

Decoding and encoding of every valid golden payload, Edge Node and Host sessions, rebirths, Primary Host handling, seq-gap handling, broker restarts, every tap rule and every probe.

## Differences

Each difference is pinned by a test (named below), so a change on either side fails.

| # | Difference | Decision | Pinned by |
| --- | --- | --- | --- |
| F1 | Tahu Java and C write UInt32 in `long_value`; the spec says `int_value`. | spbcheck writes `int_value` and reads both. | `test_spbcheck_decodes_tahu_encoded_golden_payloads` |
| F2 | Tahu accepts malformed metrics (wrong value field, missing value, null with a value) and invents a default. It also drops metrics it can't decode and keeps the rest. | spbcheck rejects the whole payload. | `TAHU_ACCEPTS_INVALID` |
| F3 | Tahu's `EdgeClient` reuses another device's aliases when two devices share metric names. A Tahu bug. | spbcheck reports `metric-unknown`. | `test_tahu_alias_bug_with_two_devices_is_still_detected` |
| F4 | The Tahu Host may decode DATA before it has processed the birth, and then fails on alias-only metrics. | spbcheck keeps sending DATA without datatypes (the spec's SHOULD). Tests wait about 1 s after births. | harness timing |
| F5 | Tahu's Edge Node can't decode a rebirth NCMD without a datatype. | spbcheck's rebirth NCMD keeps its Boolean datatype; other DATA and commands have none. | interop tests |
| F6 | Tahu's NBIRTH map doesn't keep metric order, so timestamps can go backwards. | The harness gives birth metrics one timestamp. spbcheck stays strict (`metric-order`). | interop tests |
| F7 | The Tahu Host passes faulty DATA on as data: unknown alias, wrong datatype, no timestamps, retained. It drops non-protobuf payloads silently. | spbcheck reports each one. Tahu's Host is no judge of faulty DATA. | `TAHU_HOST_FAULT_REBIRTH`, `TAHU_HOST_ACCEPTS_FAULTY_DATA` |
| F8 | While its Primary Host is offline, Tahu's Edge Node connects without a birth. | Allowed. The tap warns `edge-never-born`. | `test_probe_tahu_edge_follows_its_primary_host_offline` |
| F9 | Tahu's Host sends its CONNECT time in the offline STATE of a clean stop; the spec wants the disconnect time. | The tap reports `state-death-timestamp`. | `TAHU_HOST_CLEAN_STOP_TAP_FINDINGS` |
| F10 | DataSet, Template, File and array metrics used to cost spbcheck the whole payload. | Fixed: DataSet, Template and File metrics are kept as `unsupported`, without a value; arrays are read. | golden `unsupported/nbirth` |
| F11 | Tahu decodes a UInt8Array byte of 128 or more as a negative number (255 as -1). Its encoder is right. | spbcheck reads 0 to 255. A Tahu bug. | `TAHU_DECODES_DIFFERENTLY` |
| F12 | Tahu accepts malformed arrays: a wrong value field reads as an empty array, bytes after a BooleanArray's bits are ignored, a last string without its NUL is dropped, and bytes that are not UTF-8 are replaced. A short array costs the metric (F2). | spbcheck rejects the whole payload. | `TAHU_ACCEPTS_INVALID` |
| F13 | Tahu Java has no UUID property type: it drops a metric with a UUID property and can't encode one. It accepts malformed properties: a repeated key (the last wins), null with a value, a wrong or missing value field (read as a default). It writes UInt32 properties in `long_value` (as F1). | spbcheck reads UUID properties and rejects the whole payload on a malformed property. | `TAHU_CANNOT_READ`, `TAHU_ACCEPTS_INVALID` |

| F14 | Tahu Java's EdgeClient uses one STATE timestamp across brokers. After A goes offline, B's earlier retained online STATE is ignored until a newer message arrives. | Check freshness per broker: each Host connection has its own STATE timestamp. | `test_tahu_broker_walk` |

## Not covered

- The values inside DataSet, Template and File metrics.
- Tahu Python and Tahu C.
- The Sparkplug TCK.
