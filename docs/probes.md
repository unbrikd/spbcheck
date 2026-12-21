# Behaviour probes

Some rules are about how a client reacts. A probe sends a stimulus and judges the reaction. Each returns violation codes.

| Probe | Checks that |
| --- | --- |
| `spbcheck probe rebirth <group> <node>` | an Edge Node answers a rebirth request with NBIRTH and every DBIRTH. |
| `spbcheck probe host-state <host-id>` | a Host republishes its online STATE when someone publishes it offline. |
| `spbcheck probe seq-gap <group> --reorder-timeout S` | a Host asks for a rebirth only for an unfilled seq gap, and only after the Reorder Timeout. |

Two more are available from Python only, because they start the Edge Node themselves: `probe_primary_host_wait` and `probe_primary_host_offline` in `spbcheck.probes`.

For a controlled failover, run one tap per broker on the same machine. Bring the Primary Host online on all brokers, then take it offline on the active broker after each birth. Restore the first Host before leaving the last broker. Capture through the final birth, before stopping the node. Call `spbcheck.probes.check_broker_walk([a.records, b.records], group, node, host_id)` with the taps in configured order. The result checks for overlap, Will bdSeq across brokers, online STATE before NBIRTH, and NDEATH and DISCONNECT on each move. The merged check replaces the per-tap `bdseq-not-incremented` verdict for this walk: a single broker misses the intervening connections.

Tahu's Edge Node and Host pass every probe.
