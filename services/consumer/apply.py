"""Batched, effectively-once PostgreSQL ledger applier using per-merchant sequence guards."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import psycopg

from services.consumer.rules import (
    AuthState,
    BalanceSnapshot,
    CaptureState,
    MerchantState,
    PayoutRecord,
    apply_data_event,
)


class SequenceGapError(RuntimeError):
    """Raised when a message sequence number jumps ahead of last_seq + 1."""

    def __init__(self, merchant_id: str, expected: int, got: int) -> None:
        super().__init__(f"sequence gap on {merchant_id}: expected {expected}, got {got}")
        self.merchant_id = merchant_id
        self.expected = expected
        self.got = got


@dataclass
class BatchStats:
    applied: int = 0
    skipped: int = 0
    duplicates: int = 0
    payouts_created: int = 0


def apply_batch(
    conn: psycopg.Connection,
    messages_by_merchant: dict[str, list[dict[str, Any]]],
) -> BatchStats:
    """Apply a batch of ordered broker messages in a single READ COMMITTED transaction.

    Guarantees:
    - Deadlock-free locking: merchant rows locked FOR UPDATE in sorted merchant_id order.
    - Effectively-once: only seq == last_seq + 1 (or SKIP covering last_seq + 1) mutates state.
    - Bulk UNNEST writes minimize round trips per batch.
    """
    stats = BatchStats()
    if not messages_by_merchant:
        return stats

    sorted_merchants = sorted(messages_by_merchant.keys())

    # Pre-collect referenced auth/capture IDs for single bulk SELECTs.
    ref_auth_ids: set[str] = set()
    ref_capture_ids: set[str] = set()
    for msgs in messages_by_merchant.values():
        for m in msgs:
            if m.get("kind") != "DATA":
                continue
            ev = m["event"]
            t = ev.get("type")
            if t in ("AUTH_EXPIRY", "CAPTURE") and "ref" in ev:
                ref_auth_ids.add(ev["ref"])
            elif t in ("REFUND", "CHARGEBACK") and "ref" in ev:
                ref_capture_ids.add(ev["ref"])

    with conn.transaction():
        # Ensure merchant rows exist before locking.
        conn.execute(
            """
            INSERT INTO merchants (merchant_id)
            SELECT unnest(%s::text[])
            ON CONFLICT (merchant_id) DO NOTHING
            """,
            (sorted_merchants,),
        )

        # Lock merchant rows in deterministic sorted order to prevent deadlocks.
        rows = conn.execute(
            """
            SELECT merchant_id, currency, reserve_minor, bank_account,
                   settled_minor, held_minor, fees_minor, last_seq
            FROM merchants
            WHERE merchant_id = ANY(%s::text[])
            ORDER BY merchant_id
            FOR UPDATE
            """,
            (sorted_merchants,),
        ).fetchall()

        states: dict[str, MerchantState] = {
            r[0]: MerchantState(
                merchant_id=r[0],
                currency=r[1],
                reserve_minor=r[2],
                bank_account=r[3],
                settled_minor=r[4],
                held_minor=r[5],
                fees_minor=r[6],
                last_seq=r[7],
            )
            for r in rows
        }

        auths: dict[str, AuthState] = {}
        if ref_auth_ids:
            arows = conn.execute(
                "SELECT event_id, merchant_id, amount_minor, open FROM auths WHERE event_id = ANY(%s::text[])",
                (list(ref_auth_ids),),
            ).fetchall()
            for eid, mid, amt, is_open in arows:
                auths[eid] = AuthState(
                    event_id=eid,
                    merchant_id=mid,
                    amount_minor=amt,
                    open=is_open,
                )

        captures: dict[str, CaptureState] = {}
        if ref_capture_ids:
            crows = conn.execute(
                "SELECT event_id, merchant_id, amount_minor, refunded_minor FROM captures WHERE event_id = ANY(%s::text[])",
                (list(ref_capture_ids),),
            ).fetchall()
            for eid, mid, amt, refd in crows:
                captures[eid] = CaptureState(
                    event_id=eid,
                    merchant_id=mid,
                    amount_minor=amt,
                    refunded_minor=refd,
                )

        dirty_merchants: set[str] = set()
        dirty_auths: set[str] = set()
        dirty_captures: set[str] = set()
        snapshots: list[BalanceSnapshot] = []
        payouts: list[PayoutRecord] = []

        for mid in sorted_merchants:
            state = states[mid]
            for msg in messages_by_merchant[mid]:
                kind = msg["kind"]
                seq = int(msg["seq"])
                end_seq = int(msg.get("end_seq", seq))

                if kind == "SKIP":
                    if end_seq <= state.last_seq:
                        stats.duplicates += 1
                        continue
                    if seq > state.last_seq + 1:
                        raise SequenceGapError(mid, state.last_seq + 1, seq)
                    state.last_seq = end_seq
                    dirty_merchants.add(mid)
                    stats.skipped += 1
                    continue

                if kind == "DATA":
                    if seq <= state.last_seq:
                        stats.duplicates += 1
                        continue
                    if seq > state.last_seq + 1:
                        raise SequenceGapError(mid, state.last_seq + 1, seq)
                    res = apply_data_event(
                        state,
                        auths,
                        captures,
                        seq,
                        msg["event"],
                        dirty_auths=dirty_auths,
                        dirty_captures=dirty_captures,
                    )
                    state.last_seq = seq
                    dirty_merchants.add(mid)
                    stats.applied += 1
                    if res.snapshot is not None:
                        snapshots.append(res.snapshot)
                    if res.payout is not None:
                        payouts.append(res.payout)
                        stats.payouts_created += 1

        # Flush dirty rows in bulk using UNNEST.
        if dirty_auths:
            alist = [auths[eid] for eid in dirty_auths]
            conn.execute(
                """
                INSERT INTO auths (event_id, merchant_id, amount_minor, open)
                SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[], %s::boolean[])
                ON CONFLICT (event_id) DO UPDATE SET open = EXCLUDED.open
                """,
                (
                    [a.event_id for a in alist],
                    [a.merchant_id for a in alist],
                    [a.amount_minor for a in alist],
                    [a.open for a in alist],
                ),
            )

        if dirty_captures:
            clist = [captures[eid] for eid in dirty_captures]
            conn.execute(
                """
                INSERT INTO captures (event_id, merchant_id, amount_minor, refunded_minor)
                SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[], %s::bigint[])
                ON CONFLICT (event_id) DO UPDATE SET refunded_minor = EXCLUDED.refunded_minor
                """,
                (
                    [c.event_id for c in clist],
                    [c.merchant_id for c in clist],
                    [c.amount_minor for c in clist],
                    [c.refunded_minor for c in clist],
                ),
            )

        if snapshots:
            conn.execute(
                """
                INSERT INTO balance_history
                    (merchant_id, seq, event_time, settled_minor, held_minor, reserve_minor)
                SELECT * FROM unnest(
                    %s::text[], %s::bigint[], %s::timestamptz[],
                    %s::bigint[], %s::bigint[], %s::bigint[]
                )
                ON CONFLICT (merchant_id, seq) DO NOTHING
                """,
                (
                    [s.merchant_id for s in snapshots],
                    [s.seq for s in snapshots],
                    [s.event_time for s in snapshots],
                    [s.settled_minor for s in snapshots],
                    [s.held_minor for s in snapshots],
                    [s.reserve_minor for s in snapshots],
                ),
            )

        if payouts:
            conn.execute(
                """
                INSERT INTO payouts
                    (payout_id, merchant_id, account, currency, amount_minor, status, phase, reason)
                SELECT * FROM unnest(
                    %s::text[], %s::text[], %s::text[], %s::text[],
                    %s::bigint[], %s::text[], %s::text[], %s::text[]
                )
                ON CONFLICT (payout_id) DO NOTHING
                """,
                (
                    [p.payout_id for p in payouts],
                    [p.merchant_id for p in payouts],
                    [p.account for p in payouts],
                    [p.currency for p in payouts],
                    [p.amount_minor for p in payouts],
                    [p.status for p in payouts],
                    [p.phase for p in payouts],
                    [p.reason for p in payouts],
                ),
            )

        if dirty_merchants:
            mlist = [states[mid] for mid in sorted(dirty_merchants)]
            conn.execute(
                """
                UPDATE merchants AS m
                SET currency      = v.currency,
                    reserve_minor = v.reserve_minor,
                    bank_account  = v.bank_account,
                    settled_minor = v.settled_minor,
                    held_minor    = v.held_minor,
                    fees_minor    = v.fees_minor,
                    last_seq      = v.last_seq,
                    updated_at    = now()
                FROM unnest(
                    %s::text[], %s::text[], %s::bigint[], %s::text[],
                    %s::bigint[], %s::bigint[], %s::bigint[], %s::bigint[]
                ) AS v(
                    merchant_id, currency, reserve_minor, bank_account,
                    settled_minor, held_minor, fees_minor, last_seq
                )
                WHERE m.merchant_id = v.merchant_id
                """,
                (
                    [m.merchant_id for m in mlist],
                    [m.currency for m in mlist],
                    [m.reserve_minor for m in mlist],
                    [m.bank_account for m in mlist],
                    [m.settled_minor for m in mlist],
                    [m.held_minor for m in mlist],
                    [m.fees_minor for m in mlist],
                    [m.last_seq for m in mlist],
                ),
            )

    return stats
