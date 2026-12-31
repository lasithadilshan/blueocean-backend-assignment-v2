"""Parity test comparing services.consumer.rules against harness/ledger_events.py."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HARNESS_DIR = ROOT / "harness"
if str(HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(HARNESS_DIR))

import ledger_events as le  # noqa: E402

from services.consumer.rules import MerchantState, apply_data_event  # noqa: E402


def test_rules_parity_across_200_channels() -> None:
    ref_platform: dict[str, int] = {}
    ref_payouts: dict[str, dict] = {}
    our_platform: dict[str, int] = {}
    our_payouts: dict[str, tuple[str, int, str, str]] = {}

    for mid in le.merchant_ids(200):
        book = le.MerchantBook(mid)
        state = MerchantState(merchant_id=mid)
        auths: dict = {}
        captures: dict = {}
        snapshots: list = []

        for f in le.channel_frames(seed=42, merchant_id=mid, count=200):
            if f["kind"] != "DATA":
                continue
            ev = f["event"]
            seq = int(f["seq"])
            ref_out = le.apply_event(book, ev, ref_platform, ref_payouts)
            res = apply_data_event(state, auths, captures, seq, ev)
            state.last_seq = seq

            assert res.outcome == ref_out, f"outcome mismatch at {mid}:{seq}"
            assert state.settled_minor == book.settled
            assert state.held_minor == book.held
            assert state.available_minor == book.available
            assert state.reserve_minor == book.reserve
            assert state.bank_account == book.bank_account
            assert state.currency == book.currency

            if res.snapshot is not None:
                snapshots.append(res.snapshot)
            assert snapshots, f"missing initial snapshot at {mid}:{seq}"
            latest = snapshots[-1]
            assert latest.settled_minor == book.settled
            assert latest.held_minor == book.held
            assert (latest.settled_minor - latest.reserve_minor) == book.available

            if res.payout is not None:
                expected_status = "pending" if ref_payouts[ev["event_id"]]["status"] == "accepted" else "rejected"
                our_payouts[res.payout.payout_id] = (
                    expected_status,
                    res.payout.amount_minor,
                    res.payout.account,
                    res.payout.currency,
                )
                assert res.payout.status == expected_status

        if state.currency:
            our_platform[state.currency] = our_platform.get(state.currency, 0) + state.fees_minor

    for cur in set(ref_platform) | set(our_platform):
        assert our_platform.get(cur, 0) == ref_platform.get(cur, 0)
    assert len(our_payouts) == len(ref_payouts)
    for pid, ref_p in ref_payouts.items():
        exp_st = "pending" if ref_p["status"] == "accepted" else "rejected"
        assert our_payouts[pid] == (exp_st, ref_p["amount_minor"], ref_p["account"], ref_p["currency"])
