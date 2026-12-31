"""Payout executor with write-ahead idempotency keys and ambiguity resolution."""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
from prometheus_client import Counter
from psycopg_pool import AsyncConnectionPool

from services.payouts.bank_client import BankClient, safe_json
from services.payouts.limiter import DistributedLimiter
from services.payouts.outcome import (
    Ambiguous,
    Paid,
    PermanentFail,
    RefreshTokenAndRetry,
    RetryPreCommit,
    classify_exception,
    classify_http_response,
)
from services.payouts.token import BankTokenManager

log = logging.getLogger("payouts.executor")

PAYOUTS_PAID = Counter("payouts_paid_total", "Payouts marked paid")
PAYOUTS_FAILED = Counter("payouts_failed_total", "Payouts permanently failed", ["reason"])
PAYOUTS_AMBIGUOUS = Counter("payouts_ambiguous_total", "Payouts entering ambiguous resolution", ["reason"])
PAYOUTS_RESOLVED_PAID = Counter("payouts_resolved_paid_total", "Ambiguous payouts confirmed paid via search")
PAYOUTS_RESOLVED_ABSENT = Counter("payouts_resolved_absent_total", "Ambiguous payouts confirmed absent and re-queued")
PAYOUTS_DOUBLE_PAYMENT_ALERT = Counter("payouts_double_payment_detected_total", "CRITICAL: bank returned >1 execution for reference")
BANK_ATTEMPTS = Counter("bank_attempts_total", "Bank POST/GET outcomes", ["op", "outcome"])

# Conservative time after last_sent_at before a 0-row search proves a request did NOT commit.
# Accounts for connect(3s) + write(5s) + bank commit(1.5s) + search lag(3s) + safety margin(5.5s).
DEFAULT_MIN_ABSENT_AGE_S = 18.0
DEFAULT_FIRST_SEARCH_DELAY_S = 4.5
DEFAULT_LEASE_S = 25


@dataclass(frozen=True)
class ClaimedPayout:
    payout_id: str
    merchant_id: str
    account: str
    currency: str
    amount_minor: int
    phase: str
    generation: int
    idem_key: str | None
    key_first_sent_at: datetime | None
    last_sent_at: datetime | None
    attempts: int
    elapsed_since_send_s: float | None = None


class PayoutExecutor:
    def __init__(
        self,
        *,
        pg_pool: AsyncConnectionPool,
        bank: BankClient,
        tokens: BankTokenManager,
        limiter: DistributedLimiter,
        owner_id: str | None = None,
        min_absent_age_s: float = DEFAULT_MIN_ABSENT_AGE_S,
        first_search_delay_s: float | None = None,
        lease_s: int = DEFAULT_LEASE_S,
        search_lag_s: float = 3.0,
    ) -> None:
        self.pg = pg_pool
        self.bank = bank
        self.tokens = tokens
        self.limiter = limiter
        self.owner_id = owner_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.min_absent_age_s = min_absent_age_s
        self.first_search_delay_s = (
            max(DEFAULT_FIRST_SEARCH_DELAY_S, search_lag_s + 1.5)
            if first_search_delay_s is None
            else first_search_delay_s
        )
        self.lease_s = lease_s

    async def claim_batch(self, limit: int = 8) -> list[ClaimedPayout]:
        async with self.pg.connection() as conn:
            cur = await conn.execute(
                """
                WITH picked AS (
                    SELECT payout_id
                    FROM payouts
                    WHERE status = 'pending'
                      AND next_attempt_at <= now()
                      AND (lease_until IS NULL OR lease_until < now())
                    ORDER BY next_attempt_at, payout_id
                    FOR UPDATE SKIP LOCKED
                    LIMIT %s
                )
                UPDATE payouts p
                SET lease_owner = %s,
                    lease_until = now() + (%s || ' seconds')::interval,
                    updated_at  = now()
                FROM picked
                WHERE p.payout_id = picked.payout_id
                RETURNING p.payout_id, p.merchant_id, p.account, p.currency, p.amount_minor,
                          p.phase, p.generation, p.idem_key, p.key_first_sent_at, p.last_sent_at,
                          p.attempts,
                          CASE WHEN p.last_sent_at IS NULL THEN NULL
                               ELSE EXTRACT(EPOCH FROM (now() - p.last_sent_at)) END
                """,
                (limit, self.owner_id, str(self.lease_s)),
            )
            rows = await cur.fetchall()
        return [
            ClaimedPayout(
                payout_id=str(r[0]),
                merchant_id=str(r[1]),
                account=str(r[2]),
                currency=str(r[3]),
                amount_minor=int(r[4]),
                phase=str(r[5]),
                generation=int(r[6]),
                idem_key=str(r[7]) if r[7] is not None else None,
                key_first_sent_at=r[8],
                last_sent_at=r[9],
                attempts=int(r[10]),
                elapsed_since_send_s=float(r[11]) if r[11] is not None else None,
            )
            for r in rows
        ]

    async def process_one(self, p: ClaimedPayout) -> None:
        if p.phase in ("sending", "unknown", "resolving"):
            await self._resolve_ambiguous(p)
        else:
            await self._send_queued(p)

    async def _release_requeue(
        self,
        payout_id: str,
        *,
        phase: str,
        delay_s: float,
        bump_generation: bool = False,
        reason: str | None = None,
    ) -> None:
        async with self.pg.connection() as conn:
            if bump_generation:
                await conn.execute(
                    """
                    UPDATE payouts
                    SET phase             = %s,
                        generation        = generation + 1,
                        idem_key          = NULL,
                        key_first_sent_at = NULL,
                        reason            = COALESCE(%s, reason),
                        next_attempt_at   = now() + (%s || ' seconds')::interval,
                        lease_owner       = NULL,
                        lease_until       = NULL,
                        updated_at        = now()
                    WHERE payout_id = %s AND lease_owner = %s
                    """,
                    (phase, reason, str(max(0.0, delay_s)), payout_id, self.owner_id),
                )
            else:
                await conn.execute(
                    """
                    UPDATE payouts
                    SET phase           = %s,
                        reason          = COALESCE(%s, reason),
                        next_attempt_at = now() + (%s || ' seconds')::interval,
                        lease_owner     = NULL,
                        lease_until     = NULL,
                        updated_at      = now()
                    WHERE payout_id = %s AND lease_owner = %s
                    """,
                    (phase, reason, str(max(0.0, delay_s)), payout_id, self.owner_id),
                )

    async def _mark_paid(self, payout_id: str, bank_payout_id: str) -> None:
        async with self.pg.connection() as conn:
            await conn.execute(
                """
                UPDATE payouts
                SET status         = 'paid',
                    phase          = 'done',
                    bank_payout_id = %s,
                    reason         = NULL,
                    lease_owner    = NULL,
                    lease_until    = NULL,
                    updated_at     = now()
                WHERE payout_id = %s AND status = 'pending'
                """,
                (bank_payout_id, payout_id),
            )
        PAYOUTS_PAID.inc()

    async def _mark_failed(self, payout_id: str, reason: str) -> None:
        async with self.pg.connection() as conn:
            await conn.execute(
                """
                UPDATE payouts
                SET status      = 'failed',
                    phase       = 'done',
                    reason      = %s,
                    lease_owner = NULL,
                    lease_until = NULL,
                    updated_at  = now()
                WHERE payout_id = %s AND status = 'pending'
                """,
                (reason, payout_id),
            )
        PAYOUTS_FAILED.labels(reason=reason).inc()

    async def _record_attempt(
        self,
        payout_id: str,
        generation: int,
        idem_key: str,
        http_status: int | None,
        error: str | None,
        outcome: str,
    ) -> None:
        async with self.pg.connection() as conn:
            await conn.execute(
                """
                INSERT INTO payout_attempts
                    (payout_id, generation, idem_key, http_status, error, outcome)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (payout_id, generation, idem_key, http_status, error, outcome),
            )

    async def _send_queued(self, p: ClaimedPayout) -> None:
        if await self.limiter.in_maintenance_backoff():
            await self._release_requeue(p.payout_id, phase="queued", delay_s=2.0)
            return

        sem_member = await self.limiter.try_acquire_account_slot(p.account)
        if sem_member is None:
            await self._release_requeue(p.payout_id, phase="queued", delay_s=0.4)
            return

        try:
            if not await self.limiter.try_acquire_post_slot():
                await self._release_requeue(p.payout_id, phase="queued", delay_s=0.15)
                return

            try:
                token = await self.tokens.get_token()
            except Exception as exc:
                log.warning("token fetch failed: %s", exc, extra={"payout_id": p.payout_id})
                await self._release_requeue(p.payout_id, phase="queued", delay_s=2.0)
                return

            idem_key = f"{p.payout_id}:g{p.generation}"
            if len(idem_key) > 64:
                raise ValueError(f"idempotency key exceeds 64 chars: {idem_key}")

            # Write-ahead durable commit BEFORE sending HTTP POST.
            # If this process dies after this UPDATE, recovery sees phase='sending'
            # and executes the ambiguity resolution path rather than blind-retrying.
            async with self.pg.connection() as conn:
                cur = await conn.execute(
                    """
                    UPDATE payouts
                    SET phase             = 'sending',
                        idem_key          = %s,
                        key_first_sent_at = COALESCE(key_first_sent_at, now()),
                        last_sent_at      = now(),
                        attempts          = attempts + 1,
                        lease_until       = now() + (%s || ' seconds')::interval,
                        updated_at        = now()
                    WHERE payout_id = %s AND lease_owner = %s AND lease_until > now()
                    RETURNING payout_id
                    """,
                    (idem_key, str(self.lease_s), p.payout_id, self.owner_id),
                )
                ok = await cur.fetchone()
            if ok is None:
                log.warning("lost lease before write-ahead", extra={"payout_id": p.payout_id})
                return

            try:
                resp = await self.bank.create_payout(
                    token=token,
                    idem_key=idem_key,
                    reference=p.payout_id,
                    account=p.account,
                    amount_minor=p.amount_minor,
                    currency=p.currency,
                )
                decision = classify_http_response(
                    resp.status_code,
                    safe_json(resp),
                    dict(resp.headers),
                )
                http_status: int | None = resp.status_code
            except httpx.HTTPError as exc:
                decision = classify_exception(exc)
                http_status = None

            BANK_ATTEMPTS.labels(op="post", outcome=decision.outcome).inc()

            if isinstance(decision, Paid):
                await self._record_attempt(
                    p.payout_id, p.generation, idem_key, http_status, None, "paid"
                )
                await self._mark_paid(p.payout_id, decision.bank_payout_id)
                log.info(
                    "payout paid (replayed=%s, bank_id=%s)",
                    decision.replayed,
                    decision.bank_payout_id,
                    extra={"payout_id": p.payout_id, "merchant_id": p.merchant_id},
                )
                return

            if isinstance(decision, PermanentFail):
                await self._record_attempt(
                    p.payout_id, p.generation, idem_key, http_status, decision.reason, "failed"
                )
                await self._mark_failed(p.payout_id, decision.reason)
                log.info(
                    "payout permanently failed: %s",
                    decision.reason,
                    extra={"payout_id": p.payout_id, "merchant_id": p.merchant_id, "reason": decision.reason},
                )
                return

            if isinstance(decision, RefreshTokenAndRetry):
                await self._record_attempt(
                    p.payout_id, p.generation, idem_key, http_status, decision.reason, "auth_refresh"
                )
                try:
                    await self.tokens.get_token(failed_token=token)
                except Exception:
                    pass
                await self._release_requeue(p.payout_id, phase="queued", delay_s=0.3)
                return

            if isinstance(decision, RetryPreCommit):
                if decision.is_maintenance:
                    await self.limiter.mark_maintenance(4.0)
                await self._record_attempt(
                    p.payout_id, p.generation, idem_key, http_status, decision.reason, decision.outcome
                )
                await self._release_requeue(p.payout_id, phase="queued", delay_s=decision.backoff_s)
                return

            if isinstance(decision, Ambiguous):
                PAYOUTS_AMBIGUOUS.labels(reason=decision.reason).inc()
                await self._record_attempt(
                    p.payout_id, p.generation, idem_key, http_status, decision.reason, "ambiguous"
                )
                level = logging.ERROR if decision.alert else logging.WARNING
                log.log(
                    level,
                    "payout outcome ambiguous (%s); scheduling search resolution",
                    decision.reason,
                    extra={"payout_id": p.payout_id, "merchant_id": p.merchant_id, "reason": decision.reason},
                )
                await self._release_requeue(
                    p.payout_id,
                    phase="resolving",
                    delay_s=self.first_search_delay_s,
                    reason=decision.reason,
                )
                return
        finally:
            await self.limiter.release_account_slot(p.account, sem_member)

    async def _resolve_ambiguous(self, p: ClaimedPayout) -> None:
        if p.last_sent_at is None:
            # Never actually entered write-ahead send -> safe to queue.
            await self._release_requeue(p.payout_id, phase="queued", delay_s=0.0)
            return

        if await self.limiter.in_maintenance_backoff():
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=2.0)
            return

        if p.elapsed_since_send_s is not None:
            elapsed = max(0.0, p.elapsed_since_send_s)
        else:
            now = datetime.now(UTC)
            last_sent = p.last_sent_at
            if last_sent.tzinfo is None:
                last_sent = last_sent.replace(tzinfo=UTC)
            elapsed = max(0.0, (now - last_sent).total_seconds())

        if elapsed < self.first_search_delay_s:
            await self._release_requeue(
                p.payout_id,
                phase="resolving",
                delay_s=self.first_search_delay_s - elapsed + 0.2,
            )
            return

        if not await self.limiter.try_acquire_search_slot():
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=0.4)
            return

        try:
            token = await self.tokens.get_token()
        except Exception as exc:
            log.warning("token fetch failed during resolve: %s", exc, extra={"payout_id": p.payout_id})
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=2.0)
            return

        idem_key = p.idem_key or f"{p.payout_id}:g{p.generation}"
        try:
            resp = await self.bank.search_payouts(token=token, reference=p.payout_id)
        except httpx.HTTPError as exc:
            BANK_ATTEMPTS.labels(op="search", outcome="transport_error").inc()
            await self._record_attempt(
                p.payout_id, p.generation, idem_key, None, f"search:{type(exc).__name__}", "search_error"
            )
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=2.0)
            return

        if resp.status_code == 401:
            try:
                await self.tokens.get_token(failed_token=token)
            except Exception:
                pass
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=0.5)
            return

        if resp.status_code == 503:
            await self.limiter.mark_maintenance(4.0)
            BANK_ATTEMPTS.labels(op="search", outcome="maintenance").inc()
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=4.0)
            return

        if resp.status_code == 429:
            BANK_ATTEMPTS.labels(op="search", outcome="rate_limited").inc()
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=1.0)
            return

        if resp.status_code != 200:
            BANK_ATTEMPTS.labels(op="search", outcome=f"http_{resp.status_code}").inc()
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=2.0)
            return

        body = safe_json(resp)
        rows = body.get("data") or []
        BANK_ATTEMPTS.labels(op="search", outcome="ok").inc()

        if len(rows) >= 1:
            if len(rows) > 1:
                PAYOUTS_DOUBLE_PAYMENT_ALERT.inc()
                log.critical(
                    "DOUBLE_PAYMENT_DETECTED: %d bank executions for %s",
                    len(rows),
                    p.payout_id,
                    extra={"payout_id": p.payout_id, "merchant_id": p.merchant_id},
                )
            bank_id = str(rows[0]["payout_id"])
            await self._record_attempt(
                p.payout_id, p.generation, idem_key, 200, None, "resolved_paid"
            )
            await self._mark_paid(p.payout_id, bank_id)
            PAYOUTS_RESOLVED_PAID.inc()
            log.info(
                "ambiguous payout resolved as PAID (bank_id=%s)",
                bank_id,
                extra={"payout_id": p.payout_id, "merchant_id": p.merchant_id},
            )
            return

        # 0 rows found. Only safe to retry with a new generation once past the
        # full uncertainty window (request + commit + search lag + margin).
        if elapsed < self.min_absent_age_s:
            wait = self.min_absent_age_s - elapsed + 0.5
            await self._release_requeue(p.payout_id, phase="resolving", delay_s=wait)
            return

        await self._record_attempt(
            p.payout_id, p.generation, idem_key, 200, "absent_after_window", "resolved_absent"
        )
        PAYOUTS_RESOLVED_ABSENT.inc()
        log.info(
            "ambiguous payout confirmed absent after %.1fs; bumping generation",
            elapsed,
            extra={"payout_id": p.payout_id, "merchant_id": p.merchant_id},
        )
        await self._release_requeue(
            p.payout_id,
            phase="queued",
            delay_s=0.0,
            bump_generation=True,
            reason=None,
        )

    async def run_forever(self, stop_event: asyncio.Event, *, concurrency: int = 10) -> None:
        sem = asyncio.Semaphore(concurrency)
        tasks: set[asyncio.Task[None]] = set()

        async def _run_task(item: ClaimedPayout) -> None:
            try:
                await self.process_one(item)
            except Exception:
                log.exception("unexpected error processing payout %s", item.payout_id)
            finally:
                sem.release()

        while not stop_event.is_set():
            available = max(0, concurrency - len(tasks))
            if available == 0:
                done, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for d in done:
                    d.exception()
                continue
            try:
                claimed = await self.claim_batch(limit=available)
            except Exception as exc:
                log.warning("claim_batch failed: %s", exc)
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.5)
                except TimeoutError:
                    pass
                continue
            if not claimed:
                if tasks:
                    await asyncio.wait(tasks, timeout=0.25, return_when=asyncio.FIRST_COMPLETED)
                    tasks = {t for t in tasks if not t.done()}
                else:
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=0.25)
                    except TimeoutError:
                        pass
                continue
            for item in claimed:
                await sem.acquire()
                t = asyncio.create_task(_run_task(item))
                tasks.add(t)
            tasks = {t for t in tasks if not t.done()}

        if tasks:
            await asyncio.wait(tasks, timeout=5.0)
