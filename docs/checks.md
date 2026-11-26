# Checks, codes and coverage

## Violation codes

Every check reports a stable kebab-case code, such as `seq-gap`. `src/spbcheck/codes.py` lists each code with:
- its severity: `error` for a MUST or MUST NOT, `warning` for a SHOULD;
- the Sparkplug 3.0 requirements (`tck-id-…`) it checks.

Tests assert on codes, not on messages.

## Coverage

[`COVERAGE.md`](../COVERAGE.md) gives a status for each of the 299 testable Sparkplug 3.0 requirements. It is generated from:
- the requirement list in `spec/`, taken from the spec repo at tag `v3.0.0`;
- the codes in `codes.py`;
- `coverage.yaml`, which explains every requirement no code checks.

| Status | Meaning |
| --- | --- |
| `covered` | A code checks it. |
| `partial` | The observable part is checked. |
| `planned` | Not checked yet; the note says what is missing. |
| `service-test` | Not visible on the wire; test it inside the implementation. |
| `out-of-scope` | Not a rule for a Sparkplug client, or nothing to violate. |

Run `uv run spbcheck coverage` after a change. A test fails if `COVERAGE.md` is stale. `coverage` and `spec-ids` maintain files in a checkout, so they only run there, not from an installed spbcheck.

## Optional checks

These are not Sparkplug rules, so they are off by default:
- `--limits FILE` on `decode`, `host` and `sniff` sets decode limits. `decode` rejects a payload over one. `host` and `sniff` report it as `payload-over-limit`, a warning, and still check it. The file is TOML and sets all six limits:

  ```toml
  frame = 262144       # payload bytes
  metrics = 256        # metrics in a payload
  properties = 32      # keys in one PropertySet
  depth = 8            # PropertySet nesting
  value_bytes = 16384  # bytes in a string or bytes value
  name_bytes = 256     # bytes in a metric name or property key
  ```

- `--check NAME` on `host` and `sniff` turns on a plugin's own check, for a contract of your product. See [plugins](plugins.md).
