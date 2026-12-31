"""Async HTTP client for the Settlement Bank API (never calls /_admin)."""

from __future__ import annotations

from typing import Any

import httpx


class BankClient:
    def __init__(self, base_url: str, http_client: httpx.AsyncClient | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self._owns_client = http_client is None
        self.http = http_client or httpx.AsyncClient(
            timeout=httpx.Timeout(connect=3.0, read=10.0, write=5.0, pool=5.0),
            limits=httpx.Limits(max_connections=40, max_keepalive_connections=20),
        )

    async def create_payout(
        self,
        *,
        token: str,
        idem_key: str,
        reference: str,
        account: str,
        amount_minor: int,
        currency: str,
    ) -> httpx.Response:
        return await self.http.post(
            f"{self.base_url}/v1/payouts",
            json={
                "reference": reference,
                "account": account,
                "amount_minor": amount_minor,
                "currency": currency,
            },
            headers={
                "Authorization": f"Bearer {token}",
                "Idempotency-Key": idem_key,
            },
        )

    async def search_payouts(self, *, token: str, reference: str) -> httpx.Response:
        return await self.http.get(
            f"{self.base_url}/v1/payouts",
            params={"reference": reference},
            headers={"Authorization": f"Bearer {token}"},
            timeout=5.0,
        )

    async def close(self) -> None:
        if self._owns_client:
            await self.http.aclose()


def safe_json(resp: httpx.Response) -> dict[str, Any]:
    try:
        data = resp.json()
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}
