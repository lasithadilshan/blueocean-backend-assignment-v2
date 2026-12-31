"""Shared single-token OAuth manager backed by Redis (rebuildable on wipe)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid

import httpx
import redis.asyncio as aioredis

log = logging.getLogger("payouts.token")

TOKEN_KEY = "bank:oauth:token"
LOCK_KEY = "bank:oauth:refresh_lock"
LOCK_TTL_MS = 10_000
EXPIRY_MARGIN_S = 8.0

_RELEASE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class BankTokenManager:
    """Coordinates a single live OAuth token across all executor replicas.

    Uses a Redis lock with double-checked read so concurrent 401s trigger only one
    token issuance (respecting the bank's 1-token-per-5s throttle and avoiding
    mutual revocation storms).
    """

    def __init__(
        self,
        redis_client: aioredis.Redis,
        http_client: httpx.AsyncClient,
        bank_url: str,
        client_id: str,
        client_secret: str,
    ) -> None:
        self.r = redis_client
        self.http = http_client
        self.bank_url = bank_url.rstrip("/")
        self.client_id = client_id
        self.client_secret = client_secret
        self._local_token: str | None = None
        self._local_expires: float = 0.0
        self._local_lock = asyncio.Lock()

    async def _read_cached(self) -> tuple[str, float] | None:
        try:
            raw = await self.r.get(TOKEN_KEY)
            if raw:
                obj = json.loads(raw)
                return str(obj["token"]), float(obj["expires_at"])
        except Exception as exc:
            log.warning("redis token read failed: %s", exc)
        return None

    async def _write_cached(self, token: str, expires_at: float) -> None:
        ttl = max(5, int(expires_at - time.time()))
        try:
            await self.r.set(
                TOKEN_KEY,
                json.dumps({"token": token, "expires_at": expires_at}),
                ex=ttl,
            )
        except Exception as exc:
            log.warning("redis token write failed: %s", exc)
        self._local_token = token
        self._local_expires = expires_at

    async def get_token(self, *, failed_token: str | None = None) -> str:
        """Return a valid shared token, refreshing only if missing, expiring, or stale."""
        now = time.time()
        if failed_token is None:
            cached = await self._read_cached()
            if cached and cached[1] - now > EXPIRY_MARGIN_S:
                self._local_token, self._local_expires = cached
                return cached[0]

        async with self._local_lock:
            return await self._refresh_coordinated(failed_token)

    async def _refresh_coordinated(self, failed_token: str | None) -> str:
        lock_val = uuid.uuid4().hex
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            now = time.time()
            cached = await self._read_cached()
            if cached and cached[1] - now > EXPIRY_MARGIN_S and cached[0] != failed_token:
                self._local_token, self._local_expires = cached
                return cached[0]

            try:
                got_lock = await self.r.set(LOCK_KEY, lock_val, nx=True, px=LOCK_TTL_MS)
            except Exception:
                # If Redis is temporarily down, fall back to direct fetch carefully.
                got_lock = True

            if not got_lock:
                await asyncio.sleep(0.25)
                continue

            try:
                # Double-check after acquiring lock.
                now = time.time()
                cached = await self._read_cached()
                if cached and cached[1] - now > EXPIRY_MARGIN_S and cached[0] != failed_token:
                    self._local_token, self._local_expires = cached
                    return cached[0]

                resp = await self.http.post(
                    f"{self.bank_url}/v1/oauth/token",
                    json={"client_id": self.client_id, "client_secret": self.client_secret},
                    timeout=5.0,
                )
                if resp.status_code == 429:
                    retry_after = float(resp.headers.get("Retry-After", "2"))
                    log.info("token issuance rate limited; waiting %.1fs", retry_after)
                    await asyncio.sleep(min(retry_after, 6.0))
                    continue
                resp.raise_for_status()
                body = resp.json()
                token = str(body["access_token"])
                expires_in = float(body.get("expires_in", 60))
                expires_at = time.time() + expires_in
                await self._write_cached(token, expires_at)
                log.info("refreshed shared bank OAuth token (expires_in=%.0fs)", expires_in)
                return token
            finally:
                try:
                    await self.r.eval(_RELEASE_LUA, 1, LOCK_KEY, lock_val)
                except Exception:
                    pass

        raise RuntimeError("timed out acquiring bank OAuth token")
