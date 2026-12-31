"""Shared fixtures for integration and reproducer tests against real PostgreSQL and Redis."""

from __future__ import annotations

import os
from collections.abc import Generator

import psycopg
import pytest
import redis

from services.db.migrate import run_migrations

ADMIN_DSN = os.environ.get("ADMIN_DATABASE_URL", "postgresql://ledger:ledger@postgres:5432/postgres")
TEST_DSN = os.environ.get("TEST_DATABASE_URL", "postgresql://ledger:ledger@postgres:5432/ledger_test")
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://redis:6379/1")


@pytest.fixture(scope="session")
def test_db_dsn() -> str:
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            row = conn.execute("SELECT 1 FROM pg_database WHERE datname = 'ledger_test'").fetchone()
            if not row:
                conn.execute("CREATE DATABASE ledger_test")
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL unavailable: {exc}")
    run_migrations(TEST_DSN)
    return TEST_DSN


@pytest.fixture()
def pg_conn(test_db_dsn: str) -> Generator[psycopg.Connection, None, None]:
    conn = psycopg.connect(test_db_dsn, autocommit=True)
    conn.execute(
        "TRUNCATE TABLE merchants, auths, captures, balance_history, payouts, payout_attempts RESTART IDENTITY"
    )
    conn.execute("UPDATE reader_fence SET epoch = 0, holder = '', since = now() WHERE id = 1")
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture()
def redis_url() -> str:
    try:
        r = redis.Redis.from_url(TEST_REDIS_URL, socket_connect_timeout=1.0)
        r.ping()
        r.flushdb()
        r.close()
    except Exception as exc:
        pytest.skip(f"Redis unavailable: {exc}")
    return TEST_REDIS_URL
