# Host, sniffer and writes

## `spbcheck host <host-id>`

A Primary Host. It:
- sets an offline STATE Will (retained, QoS 1);
- publishes its online STATE after SUBACK;
- checks every message it receives;
- sends a rebirth request (NCMD `Node Control/Rebirth`) when a node's session breaks.

## `spbcheck sniff`

Records and checks every Sparkplug message and STATE. It sends nothing.

## Output

Both write one JSON line per message to stdout, or to `--output` (appended). Each line has the message and the violations found on it.

Both connect with MQTT 5 and retain-as-published, so they see each publisher's real retain flag.

## Broker restarts

When the connection drops, the Host and the sniffer reconnect every second. The Host then gets a new STATE timestamp, Will and online STATE. What a node did while they were away is unknown, so its next birth or death is taken as it is.

## `spbcheck write <group> <node> [--device D] --metric KEY:TYPE=VALUE…`

Sends one NCMD (or DCMD) and, with `--wait S`, waits until NDATA/DDATA carries every written value. KEY is an alias (digits) or a name. An array VALUE is a JSON list, e.g. `5:Int16Array=[1,2]`. Prints `{topic, written, data}` and exits 1 if nothing answered in time.

The default command follows Sparkplug. These options break it on purpose: `--datatypes`, `--no-timestamp`, `--seq N`, `--retain`, `--raw HEX`, `--copies N`.

## From Python

```python
from spbcheck.host import Host

host = Host(broker, host_id="test-host", groups=("my-group",))
host.start()
birth = host.wait_for(lambda item: item.topic and item.topic.message_type == "NBIRTH")

command = host.write("my-group", "my-node", {"Setpoint": 7}, device="my-device")
answers = host.wait_for_result(command, timeout=10)
```
