"""Redis lease-based leader election with atomic Lua CAS renew and release.

NOTE: Redis is NOT trusted for correctness. A paused leader whose lease expires
is fenced by the gateway's strictly increasing session_epoch (recorded in Postgres
and carried on every broker message) and by Postgres's per-merchant last_seq guard.
"""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
import uuid

import redis.asyncio as aioredis

log = logging.getLogger("reader.leader")

LOCK_KEY = "bosp:leader"
TTL_MS = 5_000
RENEW_INTERVAL_S = 1.5
VALIDITY_MARGIN_S = 0.6

_RENEW_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

_RELEASE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class LeaderElector:
    def __init__(
        self,
        redis_client: aioredis.Redis,
        *,
        lock_key: str = LOCK_KEY,
        ttl_ms: int = TTL_MS,
        renew_interval_s: float = RENEW_INTERVAL_S,
    ) -> None:
        self.r = redis_client
        self.lock_key = lock_key
        self.ttl_ms = ttl_ms
        self.renew_interval_s = renew_interval_s
        self.hostname = socket.gethostname()
        self.identity = f"{self.hostname}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self.is_leader = False
        self.last_renew_ok_mono = 0.0
        self.lost_event = asyncio.Event()
        self._renew_task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    def is_valid(self) -> bool:
        if not self.is_leader or self.lost_event.is_set():
            return False
        age = time.monotonic() - self.last_renew_ok_mono
        return age < (self.ttl_ms / 1000.0) - VALIDITY_MARGIN_S

    async def try_acquire(self) -> bool:
        try:
            ok = await self.r.set(self.lock_key, self.identity, nx=True, px=self.ttl_ms)
        except Exception as exc:
            log.warning("leader acquire error: %s", exc)
            return False
        if ok:
            self.is_leader = True
            self.last_renew_ok_mono = time.monotonic()
            self.lost_event.clear()
            self._stop.clear()
            self._renew_task = asyncio.create_task(self._renew_loop())
            log.info("acquired leadership", extra={"holder": self.identity})
            return True
        return False

    async def _renew_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.renew_interval_s)
                break
            except TimeoutError:
                pass
            try:
                res = await self.r.eval(_RENEW_LUA, 1, self.lock_key, self.identity, self.ttl_ms)
                if int(res or 0) == 1:
                    self.last_renew_ok_mono = time.monotonic()
                else:
                    log.warning("lost leadership lock (stolen or wiped)", extra={"holder": self.identity})
                    self.is_leader = False
                    self.lost_event.set()
                    return
            except Exception as exc:
                log.warning("leader renew failed: %s", exc, extra={"holder": self.identity})
                self.is_leader = False
                self.lost_event.set()
                return

    async def release(self) -> None:
        self._stop.set()
        if self._renew_task is not None:
            self._renew_task.cancel()
            try:
                await self._renew_task
            except (asyncio.CancelledError, Exception):
                pass
            self._renew_task = None
        if self.is_leader:
            try:
                await self.r.eval(_RELEASE_LUA, 1, self.lock_key, self.identity)
            except Exception as exc:
                log.warning("leader release error: %s", exc)
        self.is_leader = False
        self.lost_event.set()
        log.info("released leadership", extra={"holder": self.identity})
