# Golden payloads

`golden/` holds reference payloads, written by `uv run spbcheck golden golden`. A test fails if they drift from the generator.

| Files | Meaning |
| --- | --- |
| `<case>.bin` + `<case>.json` | A valid payload and its expected decode. |
| `invalid_<case>.bin` | Must be rejected as a whole. `invalid.json` gives each reason. |
| `unsupported/` | Valid payloads with DataSet, Template, File or array metrics. Decoders keep the metric, marked `"unsupported": true`, without a value. |
| `commands/` | NCMD and DCMD writes, with and without datatypes. `datatypes.json` stands in for the birth. |
| `limits/` | Payloads at and just over the limits in `limits.toml`. `limits.json` says which must be accepted. |

Use them to test another implementation: it must decode each `.bin` to the same JSON, and its own encodings must decode with `spbcheck decode` to the same values.

## JSON forms

- Bytes: `{"base64": "..."}`.
- Non-finite floats: `{"float": "nan" | "inf" | "-inf"}`.
- Integers are exact, including UInt64 max.
- Every case uses the timestamp 1700000000000.

## UInt32

Sparkplug puts UInt32 in `int_value`. Tahu Java and Tahu C write it in `long_value`. spbcheck writes `int_value` and reads both.
