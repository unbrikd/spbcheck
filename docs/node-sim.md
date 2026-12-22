# Edge Node simulator

```sh
spbcheck node-sim <scenario.yaml>
```

Plays an Edge Node from a scenario: bdSeq, the NDEATH Will, NBIRTH and DBIRTH, seq, aliases, data steps, rebirth on request, and writes. It connects with MQTT 3.1.1 and a clean session.

## Scenario

```yaml
group: my-group
node: meter-1
use_aliases: true            # default
primary_host_id: test-host   # optional: wait for this Host's online STATE
node_metrics:
  - {name: Firmware, datatype: String, value: "1.2.3"}
devices:
  - id: phase-a
    metrics:
      - name: Voltage
        datatype: Float
        value: 230.1
        properties: {engUnit: V, minimum: {type: INT32, value: 0}, maximum: 300.0}
      - {name: Current, datatype: Double, value: null}
      - {name: Limit, datatype: Float, value: 16.0, writable: true}
steps:
  - {action: data, device: phase-a, values: {Voltage: 230.4}}
  - {action: sleep, seconds: 0.5}
```

Datatypes are the scalar types (Int8 to UUID), Bytes and the arrays (Int8Array to DateTimeArray). Write Bytes as `{base64: ...}`, non-finite floats as `{float: nan}` and arrays as lists, e.g. `[1, 2]`. Examples are in `scenarios/`.

Node and device metrics can declare `properties` for every birth and rebirth. Ordinary DATA omits them. Use plain Boolean, integer (Int64), floating-point (Double) or String values, or specify the property type as above. See `scenarios/birth-properties.yaml`.

## Steps

| Step | Effect |
| --- | --- |
| `data` | NDATA (no `device`) or DDATA with the given values. |
| `sleep` | Waits `seconds`. |
| `rebirth` | NBIRTH and every DBIRTH again. |
| `ddeath` / `dbirth` | One device goes offline, or comes back. |
| `reconnect` | Drops the connection (the Will fires), reconnects with the next bdSeq. |
| `die` | Drops the connection and stops until a `connect`. |
| `connect` | Connects again with the next bdSeq and births. |

Fault steps are in [faults](faults.md).

## Writes

The simulator applies a write to a `writable` metric when the command names it (by name or alias), has the right datatype and a value, and the node or device is born. It answers with NDATA/DDATA holding the new value. It logs and ignores any other write.

The answer also echoes the properties the command metric carried, such as a request id, with their types.

`--respond NAME` adds metrics to each answer through a plugin's responder, such as a response metric your product defines. With a responder, a refused write is answered too when the responder adds a metric. See [plugins](plugins.md).

A metric's `answer` breaks this on purpose: `none`, `duplicate`, `wrong-value`, or `wrong-id` (each echoed String property gets `-wrong` appended). `answer_delay: <seconds>` answers late.

## Offline recordings

```sh
spbcheck record scenarios/*.yaml --output recordings
```

Plays each scenario without a broker and writes what a Host would receive: one `{topic, payload, qos, retain}` line per message. The clock is fixed, so the output is the same on every run. A test fails when `recordings/` is stale.
## Structured metrics

See `scenarios/structured.yaml` for a DataSet with ordered columns, types and rows, a File with base64 bytes and metadata, and a Template definition and instance. Member metrics use the golden JSON form. A partial update changes only the named members in the next birth. A `data` step with `historical: true` leaves current values alone. To omit only the metric timestamps while keeping the payload timestamp, use `metric_timestamps: false`.
