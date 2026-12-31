"""Exhaustive unit tests for every BANK-API.md response row and exception."""

from __future__ import annotations

import httpx
import pytest

from services.payouts.outcome import (
    Ambiguous,
    Paid,
    PermanentFail,
    RefreshTokenAndRetry,
    RetryPreCommit,
    classify_exception,
    classify_http_response,
)


def test_201_executed() -> None:
    d = classify_http_response(201, {"payout_id": "BP-abc", "status": "executed"})
    assert isinstance(d, Paid) and d.bank_payout_id == "BP-abc" and not d.replayed


def test_200_idempotent_replay() -> None:
    d = classify_http_response(
        200,
        {"payout_id": "BP-abc", "status": "executed"},
        headers={"Idempotent-Replayed": "true"},
    )
    assert isinstance(d, Paid) and d.bank_payout_id == "BP-abc" and d.replayed


def test_401_refreshes_token() -> None:
    d = classify_http_response(401, {"error": "invalid_token"})
    assert isinstance(d, RefreshTokenAndRetry)


def test_422_account_closed_is_permanent_fail() -> None:
    d = classify_http_response(422, {"error": "account_closed"})
    assert isinstance(d, PermanentFail) and d.reason == "account_closed"


@pytest.mark.parametrize("err", ["idempotency_key_reused", "invalid_request"])
def test_other_422_is_ambiguous_alert(err: str) -> None:
    d = classify_http_response(422, {"error": err})
    assert isinstance(d, Ambiguous) and d.alert


def test_409_too_many_inflight_retries_pre_commit() -> None:
    d = classify_http_response(409, {"error": "too_many_inflight"})
    assert isinstance(d, RetryPreCommit) and d.reason == "too_many_inflight"


def test_409_request_in_progress_is_ambiguous() -> None:
    d = classify_http_response(409, {"error": "request_in_progress"})
    assert isinstance(d, Ambiguous) and d.reason == "request_in_progress"


def test_429_respects_retry_after() -> None:
    d = classify_http_response(429, {"error": "rate_limited"}, headers={"Retry-After": "2"})
    assert isinstance(d, RetryPreCommit) and d.backoff_s == 2.0


def test_503_maintenance_and_upstream_unavailable() -> None:
    dm = classify_http_response(503, {"error": "maintenance"}, headers={"Retry-After": "30"})
    assert isinstance(dm, RetryPreCommit) and dm.is_maintenance and dm.reason == "maintenance"

    du = classify_http_response(503, {"error": "upstream_unavailable"})
    assert isinstance(du, RetryPreCommit) and not du.is_maintenance


def test_502_bad_gateway_is_ambiguous() -> None:
    d = classify_http_response(502, {"error": "bad_gateway"})
    assert isinstance(d, Ambiguous) and d.reason == "bad_gateway"


@pytest.mark.parametrize(
    "exc",
    [
        httpx.ReadTimeout("timed out"),
        httpx.ConnectError("reset"),
        httpx.RemoteProtocolError("eof"),
    ],
)
def test_transport_exceptions_are_ambiguous(exc: httpx.HTTPError) -> None:
    d = classify_exception(exc)
    assert isinstance(d, Ambiguous)
