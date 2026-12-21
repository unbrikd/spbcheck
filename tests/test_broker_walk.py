"""Tap traces for a controlled Primary Host walk between two brokers."""

from typing import Any

from spbcheck.probes import check_broker_walk


def visit(start: int, seq: int) -> list[dict[str, Any]]:
    death = "spBv1.0/G/NDEATH/N"
    state = "spBv1.0/STATE/H"
    packets: list[dict[str, Any]] = [
        {"type": "CONNECT", "client_id": "same", "will": {"topic": death, "bdseq": seq}},
        {"type": "PUBLISH", "from": "broker", "topic": state, "online": True, "timestamp": start},
        {"type": "PUBLISH", "from": "client", "topic": "spBv1.0/G/NBIRTH/N"},
        {
            "type": "PUBLISH",
            "from": "broker",
            "topic": state,
            "online": False,
            "timestamp": start + 1,
        },
        {"type": "PUBLISH", "from": "client", "topic": death},
        {"type": "DISCONNECT", "from": "client"},
    ]
    return [
        dict(p, record="packet", connection=start, monotonic_ns=start + i)
        for i, p in enumerate(packets)
    ]


def test_walk_orders_by_capture_time_and_tracks_each_host_separately() -> None:
    first = visit(0, 255) + visit(20, 1)[:3]
    backup = visit(10, 0)
    backup[1]["timestamp"] = 0
    assert check_broker_walk([first, backup], "G", "N", "H").ok
    assert not check_broker_walk([first, []], "G", "N", "H").ok
    assert "descriptor-duplicate" in check_broker_walk([first, visit(4, 0)], "G", "N", "H").codes
    assert "bdseq-not-incremented" in check_broker_walk([first, visit(10, 1)], "G", "N", "H").codes
    first[7]["timestamp"] = 0
    assert "primary-host-wait" in check_broker_walk([first, backup], "G", "N", "H").codes
    first[7]["topic"] = "spBv1.0/STATE/other"
    assert "primary-host-wait" in check_broker_walk([first, backup], "G", "N", "H").codes


def test_broker_disconnect_does_not_count_as_a_clean_departure() -> None:
    first = visit(0, 0) + visit(20, 2)[:3]
    backup = visit(10, 1)
    backup[-1]["from"] = "broker"
    assert "primary-host-offline-ignored" in check_broker_walk([first, backup], "G", "N", "H").codes
