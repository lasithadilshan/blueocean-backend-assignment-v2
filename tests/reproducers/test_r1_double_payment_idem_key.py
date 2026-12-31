"""Reproducer R1: Incumbent random Idempotency-Key + retry on 502/timeout causes double payments.

Matches incumbent/payouts.py:60-86 vs our services/payouts/executor.py.
"""

from __future__ import annotations

import json
import time
import uuid

import httpx
import psycopg
import pytest
import redis.asyncio as aioredis
from psycopg_pool import AsyncConnectionPool

from services.payouts.bank_client import BankClient
from services.payouts.executor import PayoutExecutor
from services.payouts.limiter import DistributedLimiter
from services.payouts.token import BankTokenManager


def _incumbent_send_payout(client: httpx.Client, payout: dict) -> dict:
    """Extracted logic from incumbent/payouts.py:60-86 (mints a new UUID per attempt)."""
    for _ in range(3):
        try:
            resp = client.post(
                "http://mock-bank/v1/payouts",
                json={
                    "reference": payout["payout_id"],
                    "account": payout["bank_account"],
                    "amount_minor": int(payout["amount"] * 100),
                    "currency": payout["currency"],
                },
                headers={
                    "Authorization": "Bearer tok",
                    "Idempotency-Key": str(uuid.uuid4()),  # BUG: new key every retry!
                },
                timeout=10,
            )
        except httpx.HTTPError:
            continue
        if resp.status_code in (200, 201):
            return {"status": "paid", "bank_payout_id": resp.json()["payout_id"]}
        # BUG: retries 502 bad_gateway blindly (money already moved!)
    return {"status": "failed"}


@pytest.mark.reproducer
def test_r1_incumbent_double_pays_on_502_after_commit() -> None:
    executed: list[dict] = []
    seen_keys: dict[str, dict] = {}
    calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        key = req.headers["Idempotency-Key"]
        body = json.loads(req.content)
        if key in seen_keys:
            return httpx.Response(200, json=seen_keys[key], headers={"Idempotent-Replayed": "true"})
        rec = {"payout_id": f"BP-{calls}", **body}
        executed.append(rec)
        seen_keys[key] = rec
        if calls == 1:
            return httpx.Response(502, json={"error": "bad_gateway"})  # after commit!
        return httpx.Response(201, json=rec)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res = _incumbent_send_payout(
            client,
            {"payout_id": "M-0001:42", "bank_account": "ACCT-1", "amount": 125.00, "currency": "USD"},
        )
    assert res["status"] == "paid"
    # Demonstrates the defect: bank executed the SAME payout TWICE!
    assert len(executed) == 2, f"expected incumbent to double-pay, got {len(executed)}"


@pytest.mark.reproducer
@pytest.mark.integration
async def test_r1_fixed_executes_exactly_once_on_502_after_commit(
    test_db_dsn: str,
    pg_conn: psycopg.Connection,
    redis_url: str,
) -> None:
    pg_conn.execute(
        """
        INSERT INTO payouts (payout_id, merchant_id, account, currency, amount_minor, status, phase)
        VALUES ('M-0001:42', 'M-0001', 'ACCT-1', 'USD', 12500, 'pending', 'queued')
        """
    )
    executed: list[dict] = []
    calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        if req.url.path == "/v1/oauth/token":
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 60})
        if req.url.path == "/v1/payouts" and req.method == "POST":
            calls += 1
            body = json.loads(req.content)
            rec = {"payout_id": f"BP-{calls}", **body, "committed_at": time.time() - 5}
            executed.append(rec)
            return httpx.Response(502, json={"error": "bad_gateway"})
        if req.url.path == "/v1/payouts" and req.method == "GET":
            ref = req.url.params.get("reference", "")
            return httpx.Response(200, json={"data": [e for e in executed if e["reference"] == ref]})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    r = aioredis.from_url(redis_url, decode_responses=True)
    pool = AsyncConnectionPool(test_db_dsn, min_size=1, max_size=2, open=False, kwargs={"autocommit": True})
    await pool.open(wait=True)
    try:
        ex = PayoutExecutor(
            pg_pool=pool,
            bank=BankClient("http://mock-bank", http_client=http_client),
            tokens=BankTokenManager(r, http_client, "http://mock-bank", "c", "s"),
            limiter=DistributedLimiter(r, post_rate=50.0, post_burst=10.0, search_rate=50.0, search_burst=10.0),
            first_search_delay_s=0.0,
            min_absent_age_s=0.1,
            search_lag_s=0.0,
        )
        for _ in range(4):
            for item in await ex.claim_batch(limit=4):
                await ex.process_one(item)
            pg_conn.execute("UPDATE payouts SET next_attempt_at = now() - interval '1 second' WHERE status = 'pending'")

        st = pg_conn.execute("SELECT status FROM payouts WHERE payout_id = 'M-0001:42'").fetchone()[0]
        assert st == "paid"
        # Fixed system executed the payout EXACTLY ONCE!
        assert len(executed) == 1
    finally:
        await pool.close()
        await r.aclose()
        await http_client.aclose()
