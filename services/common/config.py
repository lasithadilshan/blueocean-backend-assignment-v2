"""Environment-driven typed configuration shared across services."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_str(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw) if raw is not None and raw != "" else default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return float(raw) if raw is not None and raw != "" else default


@dataclass(frozen=True)
class Settings:
    database_url: str
    redis_url: str
    kafka_brokers: str
    kafka_topic: str
    gateway_host: str
    gateway_port: int
    gateway_client_id: str
    gateway_secret: str
    bank_url: str
    bank_client_id: str
    bank_client_secret: str
    bank_rate_limit: int
    bank_search_rate_limit: int
    bank_max_inflight_per_account: int
    bank_idempotency_ttl_s: float
    bank_search_lag_s: float
    metrics_port: int
    api_port: int
    log_level: str

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            database_url=_env_str("DATABASE_URL", "postgresql://ledger:ledger@postgres:5432/ledger"),
            redis_url=_env_str("REDIS_URL", "redis://redis:6379/0"),
            kafka_brokers=_env_str("KAFKA_BROKERS", "redpanda:9092"),
            kafka_topic=_env_str("KAFKA_TOPIC", "ledger-events"),
            gateway_host=_env_str("GATEWAY_HOST", "gateway"),
            gateway_port=_env_int("GATEWAY_PORT", 7100),
            gateway_client_id=_env_str("GATEWAY_CLIENT_ID", "bo-ledger"),
            gateway_secret=_env_str("GATEWAY_SECRET", "bo-dev-secret"),
            bank_url=_env_str("BANK_URL", "http://bank:7200").rstrip("/"),
            bank_client_id=_env_str("BANK_CLIENT_ID", "bo-settlement"),
            bank_client_secret=_env_str("BANK_CLIENT_SECRET", "bo-bank-dev-secret"),
            bank_rate_limit=_env_int("BANK_RATE_LIMIT", 20),
            bank_search_rate_limit=_env_int("BANK_SEARCH_RATE_LIMIT", 10),
            bank_max_inflight_per_account=_env_int("BANK_MAX_INFLIGHT_PER_ACCOUNT", 2),
            bank_idempotency_ttl_s=_env_float("BANK_IDEMPOTENCY_TTL_S", 120.0),
            bank_search_lag_s=_env_float("BANK_SEARCH_LAG_S", 3.0),
            metrics_port=_env_int("METRICS_PORT", 9100),
            api_port=_env_int("API_PORT", 8080),
            log_level=_env_str("LOG_LEVEL", "INFO"),
        )
