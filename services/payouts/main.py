"""Entrypoint for the payout executor service."""

from __future__ import annotations

import asyncio
import logging
import signal

from services.common.config import Settings
from services.common.db import open_async_pool
from services.common.health import OpsServer
from services.common.logging import configure_logging
from services.common.redis_client import create_async_redis
from services.payouts.bank_client import BankClient
from services.payouts.executor import PayoutExecutor
from services.payouts.limiter import DistributedLimiter
from services.payouts.token import BankTokenManager

log = logging.getLogger("payouts")


async def run() -> None:
    settings = Settings.from_env()
    configure_logging("payouts", settings.log_level)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    pg_pool = await open_async_pool(settings.database_url, min_size=2, max_size=14)
    redis_client = create_async_redis(settings.redis_url)
    bank = BankClient(settings.bank_url)
    tokens = BankTokenManager(
        redis_client=redis_client,
        http_client=bank.http,
        bank_url=settings.bank_url,
        client_id=settings.bank_client_id,
        client_secret=settings.bank_client_secret,
    )
    limiter = DistributedLimiter(
        redis_client=redis_client,
        post_rate=max(1.0, settings.bank_rate_limit * 0.9),
        post_burst=min(4.0, max(1.0, settings.bank_rate_limit * 0.25)),
        search_rate=max(1.0, settings.bank_search_rate_limit * 0.85),
        search_burst=min(3.0, max(1.0, settings.bank_search_rate_limit * 0.3)),
        max_inflight_per_account=settings.bank_max_inflight_per_account,
    )
    executor = PayoutExecutor(
        pg_pool=pg_pool,
        bank=bank,
        tokens=tokens,
        limiter=limiter,
        search_lag_s=settings.bank_search_lag_s,
    )

    async def check_pg() -> tuple[bool, str]:
        async with pg_pool.connection() as conn:
            await conn.execute("SELECT 1")
        return True, "ok"

    async def check_redis() -> tuple[bool, str]:
        await redis_client.ping()
        return True, "ok"

    ops = OpsServer(settings.metrics_port, ready_checks={"postgres": check_pg, "redis": check_redis})
    await ops.start()

    log.info(
        "payout executor started (owner=%s, bank=%s, post_rate=%.1f/s)",
        executor.owner_id,
        settings.bank_url,
        limiter.post_rate,
    )
    try:
        await executor.run_forever(stop_event, concurrency=10)
    finally:
        log.info("payout executor shutting down")
        await ops.stop()
        await bank.close()
        await redis_client.aclose()
        await pg_pool.close()


if __name__ == "__main__":
    asyncio.run(run())
