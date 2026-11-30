# EdgeX device

`spbcheck edgex-device` emulates one device of an EdgeX device service, to test an EdgeX application service without real hardware.

It comes with the `spbcheck-edgex` plugin (`plugins/edgex`). The dev environment (`make sync`) installs it. Elsewhere, install it next to spbcheck:

```sh
uv pip install ./plugins/edgex
```

```sh
spbcheck edgex-device --service field-svc --profile field-profile --device meter-1 \
  --resource Value:Int32=42 --resource Setpoint:Int32:RW=0 \
  --metadata http://127.0.0.1:59881 --bus mqtt://127.0.0.1:59000 --port 19030
```

It:
- registers the service, profile and device in Core Metadata, and removes them on stop;
- answers `GET` and `PUT /api/v3/device/name/<device>/<resource>` as Core Command calls them;
- publishes events on the EdgeX bus like a device service;
- writes one JSON record per request and per published reading to `--output`.

A resource's TYPE is an EdgeX valueType: `Int8` to `Uint64`, `Float32`, `Float64`, `Bool`, `String`, or an array of one of them but String (`Int32Array`, `BoolArray`, ...). Write an array as `[1,2]`; spaces after the commas are allowed, as EdgeX's Go services write them. The emulator publishes the text as given.

`--put-delay-ms` holds writes back, to test a caller's timeout (`--put-delay-only NAME` for some resources only).

It is not a real device service: it doesn't answer bus commands, device validation or callbacks.
