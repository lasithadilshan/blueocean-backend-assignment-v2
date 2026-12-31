"""Integration test: concurrent redelivery against real PostgreSQL applies exactly once."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from services.consumer.apply import apply_batch


def _sample_events(merchant_id: str) -> list[dict]:
    return [
        {
            "kind": "DATA",
            "channel": merchant_id,
            "seq": 1,
            "end_seq": 1,
            "epoch": 1,
            "event": {
                "event_id": f"{merchant_id}:1",
                "merchant_id": merchant_id,
                "type": "MERCHANT_CONFIG",
                "event_time": "2026-11-01T00:00:01.000Z",
                "currency": "USD",
                "reserve_minor": 1000,
                "bank_account": "ACCT-12345678",
            },
        },
        {
            "kind": "DATA",
            "channel": merchant_id,
            "seq": 2,
            "end_seq": 2,
            "epoch": 1,
            "event": {
                "event_id": f"{merchant_id}:2",
                "merchant_id": merchant_id,
                "type": "AUTH",
                "event_time": "2026-11-01T00:00:02.000Z",
                "currency": "USD",
                "amount_minor": 10_000,
            },
        },
        {
            "kind": "DATA",
            "channel": merchant_id,
            "seq": 3,
            "end_seq": 3,
            "epoch": 1,
            "event": {
                "event_id": f"{merchant_id}:3",
                "merchant_id": merchant_id,
                "type": "CAPTURE",
                "event_time": "2026-11-01T00:00:03.000Z",
                "currency": "USD",
                "ref": f"{merchant_id}:2",
                "amount_minor": 10_000,
                "fee_minor": 320,
            },
        },
        {"kind": "SKIP", "channel": merchant_id, "seq": 4, "end_seq": 5, "epoch": 1},
        {
            "kind": "DATA",
            "channel": merchant_id,
            "seq": 6,
            "end_seq": 6,
            "epoch": 1,
            "event": {
                "event_id": f"{merchant_id}:6",
                "merchant_id": merchant_id,
                "type": "PAYOUT_REQUEST",
                "event_time": "2026-11-01T00:00:06.000Z",
                "currency": "USD",
                "amount_minor": 5_000,
            },
        },
    ]


@pytest.mark.integration
def test_concurrent_duplicate_batches_apply_exactly_once(test_db_dsn: str, pg_conn: psycopg.Connection) -> None:
    msgs = {"M-0001": _sample_events("M-0001"), "M-0002": _sample_events("M-0002")}

    def worker(_i: int) -> None:
        with psycopg.connect(test_db_dsn, autocommit=True) as conn:
            apply_batch(conn, msgs)

    # Fire 6 concurrent workers redelivering the exact same batch simultaneously.
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(worker, range(6)))

    rows = pg_conn.execute(
        "SELECT merchant_id, settled_minor, held_minor, fees_minor, last_seq FROM merchants ORDER BY merchant_id"
    ).fetchall()
    assert rows == [
        ("M-0001", 4680, 0, 320, 6),
        ("M-0002", 4680, 0, 320, 6),
    ]
    assert pg_conn.execute("SELECT count(*) FROM payouts").fetchone()[0] == 2
    assert pg_conn.execute("SELECT count(*) FROM balance_history").fetchone()[0] == 8
