# MQTT tap

```sh
spbcheck tap <broker-host:port> [--port 18830] [--tls-cert CERT --tls-key KEY [--tls-client-ca CA]]
```

A broker never shows other clients' CONNECT, SUBSCRIBE or DISCONNECT. The tap sits between one client and the broker, forwards every byte unchanged and checks those packets. With `--tls-cert` and `--tls-key` it terminates client TLS (and requires a client certificate when `--tls-client-ca` is set); with `--upstream-tls` or `--upstream-ca` it connects to the upstream broker over TLS.

It checks:
- the Will: topic, payload, QoS, retain, bdSeq increment;
- Clean Session / Clean Start;
- subscriptions before births, and the birth as the first message;
- NDEATH or offline STATE before DISCONNECT, and the offline STATE timestamp;
- duplicate Edge Node ids or host ids;
- an Edge Node that keeps connecting without NBIRTH.

## Output

One JSON line per record. The `record` field says which kind:
- `packet`: every packet, with time, direction and its main fields;
- `finding`: violations found on a packet or when the connection closed;
- `close`: one per connection, with its role, births, message count and DISCONNECT reason;
- `unreachable`: a client connected while the broker could not be reached, with the time and the error. The tap closes such a connection at once, so these records show how a client retries;
- `tls-error`: a client's TLS handshake with the tap failed, with the time and the error.

## From Python

```python
with Tap(broker.host, broker.port) as tap:
    ...  # connect the client to tap.url
    assert tap.codes() == []
```
