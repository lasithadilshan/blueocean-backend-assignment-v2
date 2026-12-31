"""Entrypoint for the BOSP/1 session reader service."""

from __future__ import annotations

import asyncio
import logging
import signal

from services.common.config import Settings
from services.common.db import open_async_pool
from services.common.health import OpsServer
from services.common.logging import configure_logging
from services.common.redis_client import create_async_redis
from services.reader.leader import LeaderElector
from services.reader.publisher import BrokerPublisher
from services.reader.session import SessionRunner

log = logging.getLogger("reader")


async def run() -> None:
    settings = Settings.from_env()
    configure_logging("reader", settings.log_level)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    pg_pool = await open_async_pool(settings.database_url, min_size=1, max_size=4)
    redis_client = create_async_redis(settings.redis_url)
    publisher = BrokerPublisher(settings.kafka_brokers, settings.kafka_topic)
    elector = LeaderElector(redis_client)
    runner = SessionRunner(settings, pg_pool, redis_client, elector, publisher, stop_event)

    async def check_pg() -> tuple[bool, str]:
        async with pg_pool.connection() as conn:
            await conn.execute("SELECT 1")
        return True, "ok"

    async def check_redis() -> tuple[bool, str]:
        await redis_client.ping()
        return True, "ok"

    ops = OpsServer(settings.metrics_port, ready_checks={"postgres": check_pg, "redis": check_redis})
    await ops.start()

    log.info("reader started (host=%s, brokers=%s)", elector.hostname, settings.kafka_brokers)
    try:
        while not stop_event.is_set():
            if not await elector.try_acquire():
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.5)
                except TimeoutError:
                    pass
                continue
            backoff = 0.5
            try:
                while not stop_event.is_set() and elector.is_valid():
                    try:
                        backoff = await runner.run_once()
                    except (ConnectionError, OSError, TimeoutError, asyncio.IncompleteReadError) as exc:
                        log.warning("session disconnected: %s", exc)
                        backoff = 0.5
                    except Exception:
                        log.exception("unexpected session error")
                        backoff = 1.0
                    if backoff >= 1.5:
                        # Stepped down (e.g. superseded or rejected). Release leadership and back off.
                        break
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=backoff)
                    except TimeoutError:
                        pass
            finally:
                await elector.release()
            if not stop_event.is_set() and backoff > 0:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=backoff)
                except TimeoutError:
                    pass
    finally:
        log.info("reader shutting down")
        await ops.stop()
        await asyncio.to_thread(publisher.close)
        await redis_client.aclose()
        await pg_pool.close()


if __name__ == "__main__":
    asyncio.run(run())
