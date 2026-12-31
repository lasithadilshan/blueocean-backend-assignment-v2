"""Idempotent database migration runner guarded by a PostgreSQL advisory lock."""

from __future__ import annotations

import logging
import os
import sys
import time
from pathlib import Path

import psycopg

log = logging.getLogger("migrate")

MIGRATIONS_DIR = Path(__file__).parent / "migrations"
ADVISORY_LOCK_ID = 71001


def run_migrations(dsn: str, max_attempts: int = 30) -> list[str]:
    applied: list[str] = []
    conn: psycopg.Connection | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            conn = psycopg.connect(dsn, autocommit=False)
            break
        except psycopg.OperationalError as exc:
            if attempt == max_attempts:
                raise
            log.warning("postgres not ready (attempt %d/%d): %s", attempt, max_attempts, exc)
            time.sleep(min(2.0, 0.25 * attempt))

    assert conn is not None
    try:
        conn.execute("SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_ID,))
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version    text PRIMARY KEY,
                applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        conn.commit()

        existing = {
            row[0] for row in conn.execute("SELECT version FROM schema_migrations").fetchall()
        }
        sql_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
        for sql_file in sql_files:
            version = sql_file.name
            if version in existing:
                log.info("migration %s already applied", version)
                continue
            log.info("applying migration %s", version)
            sql = sql_file.read_text(encoding="utf-8")
            with conn.transaction():
                conn.execute(sql)
                conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (version,))
            applied.append(version)
            log.info("applied migration %s", version)
    finally:
        try:
            conn.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_ID,))
            conn.commit()
        except Exception:
            pass
        conn.close()
    return applied


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    dsn = os.environ.get("DATABASE_URL", "postgresql://ledger:ledger@postgres:5432/ledger")
    applied = run_migrations(dsn)
    log.info("migrations complete (newly applied: %d)", len(applied))
    return 0


if __name__ == "__main__":
    sys.exit(main())
