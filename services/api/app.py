"""FastAPI read API and operator observability endpoints."""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg_pool import AsyncConnectionPool

from services.common.config import Settings
from services.common.db import open_async_pool
from services.common.redis_client import create_async_redis

log = logging.getLogger("api")


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = cfg
        app.state.pg = await open_async_pool(cfg.database_url, min_size=2, max_size=20)
        app.state.redis = create_async_redis(cfg.redis_url)
        log.info("API started on :%d", cfg.api_port)
        try:
            yield
        finally:
            await app.state.redis.aclose()
            await app.state.pg.close()

    app = FastAPI(title="Blue Ocean Settlement API", version="1.0.0", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> Response:
        checks: dict[str, str] = {}
        ok = True
        pg: AsyncConnectionPool = app.state.pg
        r: aioredis.Redis = app.state.redis
        try:
            async with pg.connection() as conn:
                cur = await conn.execute("SELECT count(*) FROM schema_migrations")
                row = await cur.fetchone()
                checks["postgres"] = f"ok (migrations={row[0] if row else 0})"
        except Exception as exc:
            ok = False
            checks["postgres"] = repr(exc)
        try:
            await r.ping()
            checks["redis"] = "ok"
        except Exception as exc:
            # Redis is non-critical for reads, report status clearly without breaking readiness.
            checks["redis"] = f"degraded: {exc!r}"
        return JSONResponse(
            status_code=200 if ok else 503,
            content={"ready": ok, "checks": checks},
        )

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/v1/merchants/{merchant_id}/balance")
    async def merchant_balance(
        merchant_id: str,
        as_of: str | None = Query(default=None),
    ) -> dict[str, Any]:
        pg: AsyncConnectionPool = app.state.pg
        async with pg.connection() as conn:
            if as_of is not None:
                cur = await conn.execute(
                    """
                    SELECT settled_minor, held_minor, reserve_minor
                    FROM balance_history
                    WHERE merchant_id = %s AND event_time <= %s::timestamptz
                    ORDER BY event_time DESC, seq DESC
                    LIMIT 1
                    """,
                    (merchant_id, as_of),
                )
                row = await cur.fetchone()
                if row is None:
                    return {
                        "merchant_id": merchant_id,
                        "settled_minor": 0,
                        "held_minor": 0,
                        "available_minor": 0,
                    }
                settled, held, reserve = int(row[0]), int(row[1]), int(row[2])
                return {
                    "merchant_id": merchant_id,
                    "settled_minor": settled,
                    "held_minor": held,
                    "available_minor": settled - reserve,
                }

            cur = await conn.execute(
                """
                SELECT currency, settled_minor, held_minor, reserve_minor, last_seq
                FROM merchants
                WHERE merchant_id = %s
                """,
                (merchant_id,),
            )
            row = await cur.fetchone()
            if row is None:
                return {
                    "merchant_id": merchant_id,
                    "currency": "",
                    "settled_minor": 0,
                    "held_minor": 0,
                    "available_minor": 0,
                    "last_seq": 0,
                }
            currency = str(row[0])
            settled, held, reserve, last_seq = int(row[1]), int(row[2]), int(row[3]), int(row[4])
            return {
                "merchant_id": merchant_id,
                "currency": currency,
                "settled_minor": settled,
                "held_minor": held,
                "available_minor": settled - reserve,
                "last_seq": last_seq,
            }

    @app.get("/v1/platform/balances")
    async def platform_balances() -> dict[str, int]:
        pg: AsyncConnectionPool = app.state.pg
        async with pg.connection() as conn:
            cur = await conn.execute(
                """
                SELECT currency, COALESCE(SUM(fees_minor), 0)::bigint
                FROM merchants
                WHERE currency <> ''
                GROUP BY currency
                """
            )
            rows = await cur.fetchall()
        return {str(cur_code): int(total) for cur_code, total in rows}

    @app.get("/v1/payouts/{payout_id}")
    async def get_payout(payout_id: str) -> dict[str, Any]:
        pg: AsyncConnectionPool = app.state.pg
        async with pg.connection() as conn:
            cur = await conn.execute(
                """
                SELECT payout_id, status, bank_payout_id, reason
                FROM payouts
                WHERE payout_id = %s
                """,
                (payout_id,),
            )
            row = await cur.fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="payout not found")
        return {
            "payout_id": str(row[0]),
            "status": str(row[1]),
            "bank_payout_id": row[2],
            "reason": row[3],
        }

    @app.get("/v1/ops/status")
    async def ops_status() -> dict[str, Any]:
        pg: AsyncConnectionPool = app.state.pg
        r: aioredis.Redis = app.state.redis
        async with pg.connection() as conn:
            fence_cur = await conn.execute(
                "SELECT epoch, holder, since FROM reader_fence WHERE id = 1"
            )
            fence_row = await fence_cur.fetchone()

            m_cur = await conn.execute(
                "SELECT count(*), COALESCE(SUM(last_seq), 0)::bigint FROM merchants"
            )
            m_row = await m_cur.fetchone()

            p_cur = await conn.execute(
                "SELECT status, phase, count(*) FROM payouts GROUP BY status, phase ORDER BY status, phase"
            )
            p_rows = await p_cur.fetchall()

            e_cur = await conn.execute(
                """
                SELECT outcome, COALESCE(http_status, 0), count(*)
                FROM payout_attempts
                GROUP BY outcome, COALESCE(http_status, 0)
                ORDER BY count(*) DESC
                """
            )
            e_rows = await e_cur.fetchall()

        reader_stats: dict[str, Any] = {}
        partition_lag: dict[str, int] = {}
        try:
            raw_rs = await r.get("ops:reader:stats")
            if raw_rs:
                reader_stats = json.loads(raw_rs)
            raw_lag = await r.hgetall("ops:consumer:lag")
            partition_lag = {k: int(v) for k, v in raw_lag.items()}
        except Exception:
            pass

        return {
            "session": {
                "epoch": int(fence_row[0]) if fence_row else 0,
                "holder": str(fence_row[1]) if fence_row else "",
                "since": fence_row[2].isoformat() if fence_row and fence_row[2] else None,
            },
            "reader": reader_stats,
            "ledger": {
                "merchants": int(m_row[0]) if m_row else 0,
                "total_applied_seq": int(m_row[1]) if m_row else 0,
            },
            "broker_partition_lag": partition_lag,
            "payouts_by_state": [
                {"status": str(s), "phase": str(ph), "count": int(c)} for s, ph, c in p_rows
            ],
            "bank_attempts_by_outcome": [
                {"outcome": str(o), "http_status": int(st), "count": int(c)} for o, st, c in e_rows
            ],
        }

    return app


app = create_app()
