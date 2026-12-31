"""Cross-process Redis rate limiter (Lua token bucket) and per-account semaphore."""

from __future__ import annotations

import logging
import uuid

import redis.asyncio as aioredis

log = logging.getLogger("payouts.limiter")

# Atomic token-bucket using Redis TIME (immune to client clock skew).
# KEYS[1] = bucket key
# ARGV[1] = rate (tokens/sec)
# ARGV[2] = capacity (burst)
# ARGV[3] = cost (tokens)
_TOKEN_BUCKET_LUA = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000.0
local rate = tonumber(ARGV[1])
local cap = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil or last_ts == nil then
    tokens = cap
    last_ts = now
else
    local delta = now - last_ts
    if delta < 0 then delta = 0 end
    tokens = math.min(cap, tokens + delta * rate)
    last_ts = now
end

if tokens >= cost then
    tokens = tokens - cost
    redis.call('HMSET', KEYS[1], 'tokens', tokens, 'ts', last_ts)
    redis.call('PEXPIRE', KEYS[1], 10000)
    return 1
end

redis.call('HMSET', KEYS[1], 'tokens', tokens, 'ts', last_ts)
redis.call('PEXPIRE', KEYS[1], 10000)
return 0
"""

# Atomic per-account leased semaphore using a Redis ZSET (score = expiry unix seconds).
# KEYS[1] = semaphore key
# ARGV[1] = limit
# ARGV[2] = lease member id
# ARGV[3] = lease ttl seconds
_SEM_ACQUIRE_LUA = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000.0
local limit = tonumber(ARGV[1])
local member = ARGV[2]
local ttl = tonumber(ARGV[3])

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local count = redis.call('ZCARD', KEYS[1])
if count < limit then
    redis.call('ZADD', KEYS[1], now + ttl, member)
    redis.call('PEXPIRE', KEYS[1], math.ceil((ttl + 10) * 1000))
    return 1
end
return 0
"""


class DistributedLimiter:
    """Global token buckets + per-account in-flight semaphore backed by Redis.

    Safe to lose on Redis wipe: state rebuilds immediately from empty keys.
    The bank itself enforces the same hard limits as the outer safety net.
    """

    def __init__(
        self,
        redis_client: aioredis.Redis,
        *,
        post_rate: float = 18.0,
        post_burst: float = 4.0,
        search_rate: float = 8.0,
        search_burst: float = 3.0,
        max_inflight_per_account: int = 2,
        semaphore_ttl_s: float = 35.0,
    ) -> None:
        self.r = redis_client
        self.post_rate = max(1.0, post_rate)
        self.post_burst = max(1.0, post_burst)
        self.search_rate = max(1.0, search_rate)
        self.search_burst = max(1.0, search_burst)
        self.max_inflight_per_account = max(1, max_inflight_per_account)
        self.semaphore_ttl_s = semaphore_ttl_s

    async def try_acquire_post_slot(self) -> bool:
        try:
            res = await self.r.eval(
                _TOKEN_BUCKET_LUA, 1, "bank:rl:post", self.post_rate, self.post_burst, 1
            )
            return int(res or 0) == 1
        except Exception as exc:
            log.warning("post rate limiter redis error: %s", exc)
            return False

    async def try_acquire_search_slot(self) -> bool:
        try:
            res = await self.r.eval(
                _TOKEN_BUCKET_LUA, 1, "bank:rl:search", self.search_rate, self.search_burst, 1
            )
            return int(res or 0) == 1
        except Exception as exc:
            log.warning("search rate limiter redis error: %s", exc)
            return False

    async def try_acquire_account_slot(self, account: str) -> str | None:
        member = uuid.uuid4().hex
        try:
            res = await self.r.eval(
                _SEM_ACQUIRE_LUA,
                1,
                f"bank:inflight:{account}",
                self.max_inflight_per_account,
                member,
                self.semaphore_ttl_s,
            )
            return member if int(res or 0) == 1 else None
        except Exception as exc:
            log.warning("account semaphore acquire error (%s): %s", account, exc)
            return None

    async def release_account_slot(self, account: str, member: str) -> None:
        try:
            await self.r.zrem(f"bank:inflight:{account}", member)
        except Exception as exc:
            log.warning("account semaphore release error (%s): %s", account, exc)

    async def mark_maintenance(self, duration_s: float = 4.0) -> None:
        try:
            await self.r.set("bank:maintenance_backoff", "1", px=max(500, int(duration_s * 1000)))
        except Exception:
            pass

    async def in_maintenance_backoff(self) -> bool:
        try:
            return bool(await self.r.exists("bank:maintenance_backoff"))
        except Exception:
            return False
