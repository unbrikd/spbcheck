# Golden payloads

`golden/` holds reference payloads, written by `uv run spbcheck golden golden`. A test fails if they drift from the generator.

| Files | Meaning |
| --- | --- |
| `<case>.bin` + `<case>.json` | A valid payload and its expected decode. |
| `invalid_<case>.bin` | Must be rejected as a whole. `invalid.json` gives each reason. |
| `structured/` | NBIRTH with a DataSet, Template definition and instance, and a File. Compare decoded values with Tahu Java and round-trip the wire fields. |
| `commands/` | NCMD and DCMD writes, with and without datatypes. `datatypes.json` stands in for the birth. |
| `limits/` | Payloads at and just over the limits in `limits.toml`. `limits.json` says which must be accepted. |

Use them to test another implementation: it must decode each `.bin` to the same JSON, and its own encodings must decode with `spbcheck decode` to the same values.

To check an encoder automatically, give it a program `ENCODER <golden dir> <output dir>` that writes `<case>.bin` for every `<case>.json` (but `invalid.json`). Each case must decode to its JSON, and each metric value and property type must sit in the same protobuf field as in the golden `.bin` (UInt32 may use `long_value`). Then run:

```sh
SPBCHECK_ENCODER=/path/to/encoder uv run pytest -m encoder
```

## JSON forms

- Bytes: `{"base64": "..."}`.
- Non-finite floats: `{"float": "nan" | "inf" | "-inf"}`.
- Arrays (`array_<element>_<label>`): a JSON list of these forms; DateTimeArray as epoch milliseconds. They follow the text of Sparkplug 3.0, 6.4.16: little-endian in `bytes_value`; BooleanArray is a 4-byte count, then the bits, first value in the high bit; StringArray is NUL-terminated UTF-8. Some of the spec's own examples contradict that text; the `spec` cases use the right bytes.
- Property values (`properties_<label>`): Boolean, Int64, Double and String are plain JSON; any other basic type and a null are `{"type": "INT32", "value": 192}` (`value` null for a null); a PropertySet is `{"set": {...}}` and a PropertySetList `{"sets": [{...}, ...]}`. Keys are sorted within each set.
- Integers are exact, including UInt64 max.
- Every case uses the timestamp 1700000000000.

## UInt32

Sparkplug puts UInt32 in `int_value`. Tahu Java and Tahu C write it in `long_value`. spbcheck writes `int_value` and reads both.
