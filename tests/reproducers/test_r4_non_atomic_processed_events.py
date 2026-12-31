"""Reproducer R4: Incumbent mark_processed() outside txn with ignored conflict double-applies and loses events.

Matches incumbent/ledger_consumer.py:34-35,57-59 vs our atomic services/consumer/apply.py.
"""

from __future__ import annotations

import psycopg
import pytest

from services.consumer.apply import apply_batch


@pytest.mark.reproducer
@pytest.mark.integration
def test_r4_incumbent_mark_processed_outside_txn_double_applies_and_loses(
    test_db_dsn: str,
    pg_conn: psycopg.Connection,
) -> None:
    pg_conn.execute("DROP TABLE IF EXISTS inc_processed, inc_ledger")
    pg_conn.execute(
        """
        CREATE TABLE inc_processed (event_id text PRIMARY KEY);
        CREATE TABLE inc_ledger (id bigserial PRIMARY KEY, event_id text NOT NULL, amount_minor bigint NOT NULL);
        """
    )
    try:
        def incumbent_apply(event_id: str, amount_minor: int, crash_in_txn: bool = False) -> None:
            # autocommit=True mimics incumbent/ledger_consumer.py:29,57
            with psycopg.connect(test_db_dsn, autocommit=True) as conn:
                conn.execute("INSERT INTO inc_processed (event_id) VALUES (%s) ON CONFLICT DO NOTHING", (event_id,))
                # BUG: return value ignored, and already committed outside txn!
                with conn.transaction():
                    if crash_in_txn:
                        raise RuntimeError("simulated crash before insert")
                    conn.execute("INSERT INTO inc_ledger (event_id, amount_minor) VALUES (%s, %s)", (event_id, amount_minor))

        # 1. Double-apply on redelivery (conflict ignored!)
        incumbent_apply("M-1:1", 5000)
        incumbent_apply("M-1:1", 5000)
        total = pg_conn.execute("SELECT sum(amount_minor) FROM inc_ledger WHERE event_id = 'M-1:1'").fetchone()[0]
        assert total == 10_000  # BUG: double-applied!

        # 2. Event marked processed even when the ledger transaction rolled back!
        with pytest.raises(RuntimeError):
            incumbent_apply("M-1:2", 7000, crash_in_txn=True)
        in_processed = pg_conn.execute("SELECT count(*) FROM inc_processed WHERE event_id = 'M-1:2'").fetchone()[0]
        in_ledger = pg_conn.execute("SELECT count(*) FROM inc_ledger WHERE event_id = 'M-1:2'").fetchone()[0]
        assert in_processed == 1 and in_ledger == 0  # BUG: marked done despite rollback!
    finally:
        pg_conn.execute("DROP TABLE IF EXISTS inc_processed, inc_ledger")


@pytest.mark.reproducer
@pytest.mark.integration
def test_r4_fixed_atomic_seq_guard_prevents_double_apply(pg_conn: psycopg.Connection) -> None:
    batch = {
        "M-1": [
            {
                "kind": "DATA",
                "channel": "M-1",
                "seq": 1,
                "end_seq": 1,
                "epoch": 1,
                "event": {
                    "event_id": "M-1:1",
                    "merchant_id": "M-1",
                    "type": "MERCHANT_CONFIG",
                    "event_time": "2026-11-01T00:00:01.000Z",
                    "currency": "USD",
                    "reserve_minor": 0,
                    "bank_account": "ACCT-1",
                },
            },
            {
                "kind": "DATA",
                "channel": "M-1",
                "seq": 2,
                "end_seq": 2,
                "epoch": 1,
                "event": {
                    "event_id": "M-1:2",
                    "merchant_id": "M-1",
                    "type": "AUTH",
                    "event_time": "2026-11-01T00:00:02.000Z",
                    "currency": "USD",
                    "amount_minor": 5000,
                },
            },
        ]
    }
    apply_batch(pg_conn, batch)
    apply_batch(pg_conn, batch)  # redelivery
    held, last_seq = pg_conn.execute(
        "SELECT held_minor, last_seq FROM merchants WHERE merchant_id = 'M-1'"
    ).fetchone()
    assert (held, last_seq) == (5000, 2)
