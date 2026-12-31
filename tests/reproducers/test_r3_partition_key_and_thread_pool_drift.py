"""Reproducer R3: Incumbent event_id partition key + concurrent apply reorders per-merchant events.

Matches incumbent/session_reader.py:61 and incumbent/ledger_consumer.py:70-83,127.
"""

from __future__ import annotations

import hashlib

import pytest

from services.consumer.rules import MerchantState, apply_data_event


def _partition_for(key: str, partitions: int = 12) -> int:
    return int(hashlib.md5(key.encode()).hexdigest(), 16) % partitions


def _incumbent_apply_sequence(events: list[dict]) -> dict[str, int]:
    """Simplified incumbent rules (incumbent/ledger_consumer.py:67-89) without open-auth checks."""
    held = 0
    settled = 0
    held_by_auth: dict[str, int] = {}
    for ev in events:
        t = ev["type"]
        if t == "AUTH":
            held_by_auth[ev["event_id"]] = ev["amount_minor"]
            held += ev["amount_minor"]
        elif t == "CAPTURE":
            amt = held_by_auth.get(ev["ref"])
            if amt is None:
                continue  # BUG: dropped because CAPTURE ran before AUTH!
            held -= amt
            settled += ev["amount_minor"] - ev["fee_minor"]
        elif t == "AUTH_EXPIRY":
            amt = held_by_auth.get(ev["ref"])
            if amt is not None:
                held -= amt
    return {"settled": settled, "held": held}


@pytest.mark.reproducer
def test_r3_incumbent_event_id_key_scatters_merchant_and_drifts_balances() -> None:
    events = [
        {"event_id": "M-0001:1", "merchant_id": "M-0001", "type": "MERCHANT_CONFIG", "event_time": "2026-11-01T00:00:01.000Z", "currency": "USD", "reserve_minor": 0, "bank_account": "ACCT-1"},
        {"event_id": "M-0001:2", "merchant_id": "M-0001", "type": "AUTH", "event_time": "2026-11-01T00:00:02.000Z", "currency": "USD", "amount_minor": 10_000},
        {"event_id": "M-0001:3", "merchant_id": "M-0001", "type": "CAPTURE", "event_time": "2026-11-01T00:00:03.000Z", "currency": "USD", "ref": "M-0001:2", "amount_minor": 10_000, "fee_minor": 320},
        {"event_id": "M-0001:4", "merchant_id": "M-0001", "type": "AUTH", "event_time": "2026-11-01T00:00:04.000Z", "currency": "USD", "amount_minor": 5_000},
        {"event_id": "M-0001:5", "merchant_id": "M-0001", "type": "AUTH_EXPIRY", "event_time": "2026-11-01T00:00:05.000Z", "currency": "USD", "ref": "M-0001:4"},
    ]

    # Incumbent keys by event_id -> scattered across multiple partitions.
    inc_partitions = {_partition_for(ev["event_id"]) for ev in events}
    assert len(inc_partitions) > 1

    # Out-of-order execution (CAPTURE before AUTH, AUTH_EXPIRY before AUTH).
    reordered = [events[0], events[2], events[1], events[4], events[3]]
    inc_bal = _incumbent_apply_sequence(reordered)
    # Balance drifted wildly: settled is 0 instead of 9680; held is 15000 instead of 0!
    assert inc_bal == {"settled": 0, "held": 15_000}

    # Fixed system keys by merchant_id -> ALL events map to the exact same partition.
    fixed_partitions = {_partition_for(ev["merchant_id"]) for ev in events}
    assert len(fixed_partitions) == 1

    # Applied in sequence order -> exact balance!
    state = MerchantState(merchant_id="M-0001")
    auths: dict = {}
    captures: dict = {}
    for seq, ev in enumerate(events, start=1):
        apply_data_event(state, auths, captures, seq, ev)
        state.last_seq = seq
    assert state.settled_minor == 9680
    assert state.held_minor == 0
