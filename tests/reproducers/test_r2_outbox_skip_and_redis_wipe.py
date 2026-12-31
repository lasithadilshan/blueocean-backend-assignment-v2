"""Reproducer R2: Incumbent bigserial outbox cursor skips out-of-order commits & Redis wipe re-sends paid rows.

Matches incumbent/payouts.py:89-111 vs our SKIP LOCKED + status='pending' claim.
"""

from __future__ import annotations

import psycopg
import pytest
import redis
import redis.asyncio as aioredis
from psycopg_pool import AsyncConnectionPool

from services.payouts.bank_client import BankClient
from services.payouts.executor import PayoutExecutor
from services.payouts.limiter import DistributedLimiter
from services.payouts.token import BankTokenManager


@pytest.mark.reproducer
@pytest.mark.integration
def test_r2_incumbent_outbox_cursor_skips_late_commit_and_resends_on_redis_wipe(
    test_db_dsn: str,
    pg_conn: psycopg.Connection,
    redis_url: str,
) -> None:
    pg_conn.execute("DROP TABLE IF EXISTS inc_outbox, inc_payouts")
    pg_conn.execute(
        """
        CREATE TABLE inc_payouts (
            payout_id text PRIMARY KEY,
            status text NOT NULL
        );
        CREATE TABLE inc_outbox (
            id bigserial PRIMARY KEY,
            payout_id text NOT NULL
        );
        """
    )

    # Transaction A allocates outbox id=1 first, but commits AFTER Transaction B (id=2).
    tx_a = psycopg.connect(test_db_dsn, autocommit=False)
    tx_b = psycopg.connect(test_db_dsn, autocommit=False)
    try:
        tx_a.execute("INSERT INTO inc_payouts VALUES ('P-LATE', 'accepted')")
        id_a = tx_a.execute("INSERT INTO inc_outbox (payout_id) VALUES ('P-LATE') RETURNING id").fetchone()[0]

        tx_b.execute("INSERT INTO inc_payouts VALUES ('P-FAST', 'accepted')")
        id_b = tx_b.execute("INSERT INTO inc_outbox (payout_id) VALUES ('P-FAST') RETURNING id").fetchone()[0]
        assert id_a < id_b
        tx_b.commit()  # id=2 is visible now; id=1 is NOT!

        r = redis.Redis.from_url(redis_url, decode_responses=True)
        last_id = int(r.get("payouts:outbox:last_id:0") or 0)
        sent: list[str] = []

        # Poll 1: sees only P-FAST (id=2), advances cursor to 2.
        rows = pg_conn.execute(
            "SELECT o.id, p.payout_id FROM inc_outbox o JOIN inc_payouts p USING (payout_id) "
            "WHERE o.id > %s ORDER BY o.id",
            (last_id,),
        ).fetchall()
        for oid, pid in rows:
            sent.append(pid)
            pg_conn.execute("UPDATE inc_payouts SET status = 'paid' WHERE payout_id = %s", (pid,))
            last_id = oid
            r.set("payouts:outbox:last_id:0", last_id)

        # Now Transaction A commits id=1!
        tx_a.commit()

        # Poll 2: WHERE o.id > 2 permanently skips P-LATE (id=1)!
        rows2 = pg_conn.execute(
            "SELECT o.id, p.payout_id FROM inc_outbox o JOIN inc_payouts p USING (payout_id) "
            "WHERE o.id > %s ORDER BY o.id",
            (last_id,),
        ).fetchall()
        assert rows2 == []
        assert sent == ["P-FAST"]  # BUG 1: P-LATE was NEVER sent!

        # Redis wipe resets cursor to 0; query has NO status='pending' filter -> re-sends P-FAST!
        r.flushdb()
        last_id = int(r.get("payouts:outbox:last_id:0") or 0)
        rows3 = pg_conn.execute(
            "SELECT o.id, p.payout_id FROM inc_outbox o JOIN inc_payouts p USING (payout_id) "
            "WHERE o.id > %s ORDER BY o.id",
            (last_id,),
        ).fetchall()
        assert [pid for _, pid in rows3] == ["P-LATE", "P-FAST"]  # BUG 2: already-paid P-FAST re-sent!
        r.close()
    finally:
        tx_a.close()
        tx_b.close()
        pg_conn.execute("DROP TABLE IF EXISTS inc_outbox, inc_payouts")


@pytest.mark.reproducer
@pytest.mark.integration
async def test_r2_fixed_skip_locked_claims_late_commit_and_survives_redis_wipe(
    test_db_dsn: str,
    pg_conn: psycopg.Connection,
    redis_url: str,
) -> None:
    tx_a = psycopg.connect(test_db_dsn, autocommit=False)
    tx_b = psycopg.connect(test_db_dsn, autocommit=False)
    r = aioredis.from_url(redis_url, decode_responses=True)
    pool = AsyncConnectionPool(test_db_dsn, min_size=1, max_size=2, open=False, kwargs={"autocommit": True})
    await pool.open(wait=True)
    try:
        tx_a.execute(
            "INSERT INTO payouts (payout_id, merchant_id, account, currency, amount_minor, status, phase) "
            "VALUES ('P-LATE', 'M-1', 'ACCT-1', 'USD', 1000, 'pending', 'queued')"
        )
        tx_b.execute(
            "INSERT INTO payouts (payout_id, merchant_id, account, currency, amount_minor, status, phase) "
            "VALUES ('P-FAST', 'M-1', 'ACCT-1', 'USD', 1000, 'pending', 'queued')"
        )
        tx_b.commit()

        ex = PayoutExecutor(
            pg_pool=pool,
            bank=BankClient("http://unused"),
            tokens=BankTokenManager(r, BankClient("http://unused").http, "http://unused", "c", "s"),
            limiter=DistributedLimiter(r),
        )
        # Claim 1 sees P-FAST, mark it paid.
        batch1 = await ex.claim_batch(limit=10)
        assert [p.payout_id for p in batch1] == ["P-FAST"]
        await ex._mark_paid("P-FAST", "BP-1")

        # Late commit of P-LATE + Redis wipe.
        tx_a.commit()
        await r.flushdb()

        # Claim 2 sees ONLY P-LATE (never skips it, never re-sends P-FAST)!
        batch2 = await ex.claim_batch(limit=10)
        assert [p.payout_id for p in batch2] == ["P-LATE"]
    finally:
        await pool.close()
        await r.aclose()
        tx_a.close()
        tx_b.close()
