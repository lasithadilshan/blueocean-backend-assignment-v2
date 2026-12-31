"""PostgreSQL connection helpers with retry."""

from __future__ import annotations

import asyncio
import logging

import psycopg
from psycopg_pool import AsyncConnectionPool

log = logging.getLogger("db")


async def open_async_pool(
    dsn: str,
    *,
    min_size: int = 2,
    max_size: int = 16,
    max_attempts: int = 30,
) -> AsyncConnectionPool:
    pool = AsyncConnectionPool(
        conninfo=dsn,
        min_size=min_size,
        max_size=max_size,
        open=False,
        timeout=10.0,
        kwargs={"autocommit": True},
    )
    for attempt in range(1, max_attempts + 1):
        try:
            await pool.open(wait=True, timeout=10.0)
            return pool
        except Exception as exc:
            if attempt == max_attempts:
                await pool.close()
                raise
            log.warning("postgres pool open failed (%d/%d): %s", attempt, max_attempts, exc)
            await asyncio.sleep(min(2.0, 0.25 * attempt))
    return pool


def connect_sync_with_retry(dsn: str, max_attempts: int = 30) -> psycopg.Connection:
    import time

    for attempt in range(1, max_attempts + 1):
        try:
            return psycopg.connect(dsn, autocommit=False)
        except psycopg.OperationalError as exc:
            if attempt == max_attempts:
                raise
            log.warning("postgres sync connect failed (%d/%d): %s", attempt, max_attempts, exc)
            time.sleep(min(2.0, 0.25 * attempt))
    raise RuntimeError("unreachable")
