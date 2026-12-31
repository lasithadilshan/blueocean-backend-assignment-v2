"""Redis async client helper (Redis is non-durable coordination only)."""

from __future__ import annotations

import redis.asyncio as aioredis


def create_async_redis(url: str) -> aioredis.Redis:
    return aioredis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=2.0,
        socket_timeout=2.0,
        retry_on_timeout=True,
        health_check_interval=15,
    )
