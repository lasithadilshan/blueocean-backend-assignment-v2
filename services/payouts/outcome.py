"""Pure classifier for every Settlement Bank API response and transport failure."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Paid:
    bank_payout_id: str
    replayed: bool
    outcome: str = "paid"


@dataclass(frozen=True)
class PermanentFail:
    reason: str
    outcome: str = "permanent_fail"


@dataclass(frozen=True)
class RefreshTokenAndRetry:
    reason: str = "invalid_token"
    outcome: str = "auth_refresh"


@dataclass(frozen=True)
class RetryPreCommit:
    reason: str
    backoff_s: float
    is_maintenance: bool = False
    outcome: str = "retry_pre_commit"


@dataclass(frozen=True)
class Ambiguous:
    reason: str
    alert: bool = False
    outcome: str = "ambiguous"


Decision = Paid | PermanentFail | RefreshTokenAndRetry | RetryPreCommit | Ambiguous


def _parse_retry_after(headers: dict[str, str] | None, default: float) -> float:
    if not headers:
        return default
    raw = headers.get("retry-after") or headers.get("Retry-After")
    if raw is None:
        return default
    try:
        val = float(raw)
        return max(0.2, val)
    except ValueError:
        return default


def classify_http_response(
    status_code: int,
    body: dict[str, Any] | None,
    headers: dict[str, str] | None = None,
) -> Decision:
    """Classify an HTTP response from POST /v1/payouts per BANK-API.md."""
    data = body or {}
    err = str(data.get("error", ""))
    hdrs = {k.lower(): v for k, v in (headers or {}).items()}

    if status_code in (200, 201):
        pid = data.get("payout_id")
        if not pid:
            return Ambiguous(reason="missing_payout_id_in_2xx", alert=True)
        replayed = hdrs.get("idempotent-replayed", "").lower() == "true" or status_code == 200
        return Paid(bank_payout_id=str(pid), replayed=replayed)

    if status_code == 401:
        return RefreshTokenAndRetry(reason=err or "invalid_token")

    if status_code == 422:
        if err == "account_closed":
            return PermanentFail(reason="account_closed")
        # idempotency_key_reused or invalid_request: indicates a bug or mismatch;
        # never blind-retry.
        return Ambiguous(reason=err or "unprocessable_422", alert=True)

    if status_code == 409:
        if err == "too_many_inflight":
            return RetryPreCommit(reason="too_many_inflight", backoff_s=0.8)
        # request_in_progress or unknown 409: money may be committing right now.
        return Ambiguous(reason=err or "request_in_progress")

    if status_code == 429:
        wait = _parse_retry_after(headers, 1.0)
        return RetryPreCommit(reason=err or "rate_limited", backoff_s=min(wait, 5.0))

    if status_code == 503:
        if err == "maintenance":
            wait = _parse_retry_after(headers, 5.0)
            return RetryPreCommit(
                reason="maintenance",
                backoff_s=min(wait, 6.0),
                is_maintenance=True,
                outcome="maintenance",
            )
        if err == "upstream_unavailable":
            return RetryPreCommit(reason="upstream_unavailable", backoff_s=1.0)
        # Unknown 503: play it safe and treat as ambiguous.
        return Ambiguous(reason=err or "unknown_503")

    if status_code == 502:
        return Ambiguous(reason=err or "bad_gateway")

    return Ambiguous(reason=f"http_{status_code}:{err}" if err else f"http_{status_code}", alert=True)


def classify_exception(exc: BaseException) -> Ambiguous:
    """Any transport/timeout failure after sending POST leaves the outcome ambiguous."""
    return Ambiguous(reason=f"transport:{type(exc).__name__}")
