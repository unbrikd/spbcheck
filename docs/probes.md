# Behaviour probes

Some rules are about how a client reacts. A probe sends a stimulus and judges the reaction. Each returns violation codes.

| Probe | Checks that |
| --- | --- |
| `spbcheck probe rebirth <group> <node>` | an Edge Node answers a rebirth request with NBIRTH and every DBIRTH. |
| `spbcheck probe host-state <host-id>` | a Host republishes its online STATE when someone publishes it offline. |
| `spbcheck probe seq-gap <group> --reorder-timeout S` | a Host asks for a rebirth only for an unfilled seq gap, and only after the Reorder Timeout. |

Two more are available from Python only, because they start the Edge Node themselves: `probe_primary_host_wait` and `probe_primary_host_offline` in `spbcheck.probes`.

Tahu's Edge Node and Host pass every probe.
