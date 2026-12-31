"""Integration test: PayoutExecutor against real Postgres + Redis + fault-injecting mock bank."""

from __future__ import annotations

import json
import time

import httpx
import psycopg
import pytest
import redis.asyncio as aioredis
from psycopg_pool import AsyncConnectionPool

from services.payouts.bank_client import BankClient
from services.payouts.executor import PayoutExecutor
from services.payouts.limiter import DistributedLimiter
from services.payouts.token import BankTokenManager


@pytest.mark.integration
async def test_executor_ambiguity_and_closed_account(
    test_db_dsn: str,
    pg_conn: psycopg.Connection,
    redis_url: str,
) -> None:
    # Seed 3 payouts:
    #   P-502: bank commits, returns 502 bad_gateway -> resolver finds it -> PAID (1 execution!)
    #   P-CLOSED: bank returns 422 account_closed -> FAILED, never retried (0 executions!)
    #   P-ABSENT: bank times out before committing -> resolver confirms absent -> retry -> PAID (1 execution!)
    pg_conn.execute(
        """
        INSERT INTO payouts (payout_id, merchant_id, account, currency, amount_minor, status, phase)
        VALUES
            ('M-1:10', 'M-1', 'ACCT-1', 'USD', 5000, 'pending', 'queued'),
            ('M-2:10', 'M-2', 'ACCT-CLOSED', 'USD', 4000, 'pending', 'queued'),
            ('M-3:10', 'M-3', 'ACCT-3', 'USD', 3000, 'pending', 'queued')
        """
    )

    executed: list[dict] = []
    seen_counts: dict[str, int] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/oauth/token":
            return httpx.Response(200, json={"access_token": "tok-1", "expires_in": 60})
        if req.url.path == "/v1/payouts" and req.method == "POST":
            body = json.loads(req.content)
            ref = body["reference"]
            seen_counts[ref] = seen_counts.get(ref, 0) + 1
            if ref == "M-2:10":
                return httpx.Response(422, json={"error": "account_closed"})
            if ref == "M-1:10":
                if seen_counts[ref] == 1:
                    executed.append({"payout_id": "BP-1", **body, "committed_at": time.time() - 5})
                    return httpx.Response(502, json={"error": "bad_gateway"})
                return httpx.Response(200, json={"payout_id": "BP-1", "status": "executed"})
            if ref == "M-3:10":
                if seen_counts[ref] == 1:
                    # Simulate pre-commit timeout (not recorded in executed)
                    raise httpx.ReadTimeout("simulated timeout before commit")
                executed.append({"payout_id": "BP-3", **body, "committed_at": time.time() - 5})
                return httpx.Response(201, json={"payout_id": "BP-3", "status": "executed"})
        if req.url.path == "/v1/payouts" and req.method == "GET":
            ref = req.url.params.get("reference", "")
            rows = [r for r in executed if r["reference"] == ref]
            return httpx.Response(200, json={"data": rows, "as_of": time.time()})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    http_client = httpx.AsyncClient(transport=transport)
    r = aioredis.from_url(redis_url, decode_responses=True)
    pool = AsyncConnectionPool(test_db_dsn, min_size=1, max_size=4, open=False, kwargs={"autocommit": True})
    await pool.open(wait=True)
    try:
        bank = BankClient("http://mock-bank", http_client=http_client)
        tokens = BankTokenManager(r, http_client, "http://mock-bank", "cid", "sec")
        limiter = DistributedLimiter(r, post_rate=50.0, post_burst=10.0, search_rate=50.0, search_burst=10.0)
        ex = PayoutExecutor(
            pg_pool=pool,
            bank=bank,
            tokens=tokens,
            limiter=limiter,
            first_search_delay_s=0.05,
            min_absent_age_s=0.1,
            search_lag_s=0.0,
        )
        # Drive executor iterations until all terminal.
        for _ in range(10):
            batch = await ex.claim_batch(limit=10)
            for item in batch:
                await ex.process_one(item)
            rows = pg_conn.execute("SELECT payout_id, status FROM payouts ORDER BY payout_id").fetchall()
            if all(st in ("paid", "failed", "rejected") for _, st in rows):
                break
            await __import__("asyncio").sleep(0.15)
            # Fast-forward next_attempt_at so test completes immediately.
            pg_conn.execute("UPDATE payouts SET next_attempt_at = now() - interval '1 second' WHERE status = 'pending'")

        rows = dict(pg_conn.execute("SELECT payout_id, status FROM payouts").fetchall())
        assert rows == {"M-1:10": "paid", "M-2:10": "failed", "M-3:10": "paid"}
        # Zero double payments and closed account never retried!
        refs = [e["reference"] for e in executed]
        assert sorted(refs) == ["M-1:10", "M-3:10"]
        assert seen_counts["M-2:10"] == 1
    finally:
        await pool.close()
        await r.aclose()
        await http_client.aclose()
