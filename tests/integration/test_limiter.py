"""Integration tests for Redis Lua token bucket and per-account semaphore."""

from __future__ import annotations

import asyncio
import time

import pytest
import redis.asyncio as aioredis

from services.payouts.limiter import DistributedLimiter


@pytest.mark.integration
async def test_per_account_semaphore_enforces_max_2(redis_url: str) -> None:
    r = aioredis.from_url(redis_url, decode_responses=True)
    try:
        lim = DistributedLimiter(r, max_inflight_per_account=2, semaphore_ttl_s=10.0)
        s1 = await lim.try_acquire_account_slot("ACCT-1")
        s2 = await lim.try_acquire_account_slot("ACCT-1")
        s3 = await lim.try_acquire_account_slot("ACCT-1")
        assert s1 is not None and s2 is not None and s3 is None

        # Other accounts are unaffected.
        other = await lim.try_acquire_account_slot("ACCT-2")
        assert other is not None

        await lim.release_account_slot("ACCT-1", s1)
        s4 = await lim.try_acquire_account_slot("ACCT-1")
        assert s4 is not None

        # Wipe Redis mid-flight -> rebuilds cleanly from empty state.
        await r.flushdb()
        s5 = await lim.try_acquire_account_slot("ACCT-1")
        assert s5 is not None
    finally:
        await r.aclose()


@pytest.mark.integration
async def test_token_bucket_caps_concurrent_rate(redis_url: str) -> None:
    r = aioredis.from_url(redis_url, decode_responses=True)
    try:
        lim = DistributedLimiter(r, post_rate=10.0, post_burst=2.0)
        granted = 0
        start = time.monotonic()

        async def worker() -> None:
            nonlocal granted
            while time.monotonic() - start < 0.6:
                if await lim.try_acquire_post_slot():
                    granted += 1
                await asyncio.sleep(0.01)

        await asyncio.gather(*(worker() for _ in range(4)))
        # In 0.6s with burst=2 and rate=10/s, upper bound is ~8 slots (allow tiny clock jitter).
        assert 4 <= granted <= 10, f"unexpected granted count: {granted}"
    finally:
        await r.aclose()
