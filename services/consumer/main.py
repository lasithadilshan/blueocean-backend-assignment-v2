"""Kafka/Redpanda consumer process applying batches to PostgreSQL in per-merchant order."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import socket
import threading
import time
from collections import defaultdict
from typing import Any

import psycopg
import redis
from confluent_kafka import Consumer, KafkaError, TopicPartition
from prometheus_client import Counter, Gauge

from services.common.config import Settings
from services.common.db import connect_sync_with_retry
from services.common.health import OpsServer
from services.common.logging import configure_logging
from services.consumer.apply import SequenceGapError, apply_batch

log = logging.getLogger("consumer")

EVENTS_APPLIED = Counter("ledger_events_applied_total", "DATA events applied to PostgreSQL")
EVENTS_SKIPPED = Counter("ledger_events_skipped_total", "SKIP frames applied to PostgreSQL")
EVENTS_DUPLICATES = Counter("ledger_duplicates_skipped_total", "Duplicate events ignored by seq guard")
STALE_EPOCH_DROPPED = Counter("ledger_stale_epoch_dropped_total", "Messages dropped with stale session_epoch")
SEQUENCE_GAPS = Counter("ledger_sequence_gaps_total", "Unexpected sequence gaps in consumer")
BATCH_ERRORS = Counter("ledger_batch_errors_total", "Errors applying ledger batches")
PARTITION_LAG = Gauge("ledger_partition_lag", "Broker consumer lag per partition", ["partition"])
CONSUMER_READY = Gauge("ledger_consumer_ready", "1 when consumer loop is connected")


def consumer_loop(settings: Settings, stop_event: threading.Event) -> None:
    hostname = socket.gethostname()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_brokers,
            "group.id": "ledger-consumers",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
            "session.timeout.ms": 15_000,
            "heartbeat.interval.ms": 3_000,
            "max.poll.interval.ms": 300_000,
            "fetch.min.bytes": 1,
            "fetch.wait.max.ms": 25,
        }
    )

    max_epoch_by_partition: dict[int, int] = {}
    assigned_partitions: list[TopicPartition] = []
    last_lag_report = 0.0
    r_client = redis.Redis.from_url(settings.redis_url, decode_responses=True, socket_timeout=1.0)

    def on_assign(_c: Consumer, parts: list[TopicPartition]) -> None:
        nonlocal assigned_partitions
        assigned_partitions = list(parts)
        log.info("assigned %d partitions: %s", len(parts), [p.partition for p in parts])

    def on_revoke(_c: Consumer, parts: list[TopicPartition]) -> None:
        for p in parts:
            max_epoch_by_partition.pop(p.partition, None)
            try:
                PARTITION_LAG.remove(str(p.partition))
            except KeyError:
                pass
        log.info("revoked %d partitions: %s", len(parts), [p.partition for p in parts])

    def on_lost(_c: Consumer, parts: list[TopicPartition]) -> None:
        for p in parts:
            max_epoch_by_partition.pop(p.partition, None)
        log.warning("lost %d partitions: %s", len(parts), [p.partition for p in parts])

    consumer.subscribe([settings.kafka_topic], on_assign=on_assign, on_revoke=on_revoke, on_lost=on_lost)
    conn: psycopg.Connection | None = None
    CONSUMER_READY.set(1)

    def ensure_conn() -> psycopg.Connection:
        nonlocal conn
        if conn is None or conn.closed or conn.broken:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            conn = connect_sync_with_retry(settings.database_url)
        return conn

    try:
        while not stop_event.is_set():
            msgs = consumer.consume(num_messages=1000, timeout=0.05)
            now = time.monotonic()

            # Periodically report partition lag for operator observability.
            if assigned_partitions and (now - last_lag_report) >= 2.0:
                last_lag_report = now
                lag_map: dict[str, int] = {}
                try:
                    positions = consumer.position(assigned_partitions)
                    for tp in positions:
                        try:
                            if tp.offset < 0:
                                continue
                            _lo, hi = consumer.get_watermark_offsets(tp, timeout=1.0, cached=False)
                            lag = max(0, hi - tp.offset)
                            PARTITION_LAG.labels(partition=str(tp.partition)).set(lag)
                            lag_map[str(tp.partition)] = lag
                        except Exception:
                            pass
                    if lag_map:
                        r_client.hset("ops:consumer:lag", mapping={f"{p}": str(v) for p, v in lag_map.items()})
                        r_client.expire("ops:consumer:lag", 30)
                except Exception:
                    pass

            if not msgs:
                continue

            by_merchant: dict[str, list[dict[str, Any]]] = defaultdict(list)
            # Track highest offset + 1 per partition in this batch.
            commit_offsets: dict[int, int] = {}
            valid_count = 0

            for msg in msgs:
                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    log.warning("kafka consumer error: %s", err)
                    continue
                part = msg.partition()
                commit_offsets[part] = max(commit_offsets.get(part, 0), msg.offset() + 1)
                payload = json.loads(msg.value())
                epoch = int(payload.get("epoch", 0))
                cur_max = max_epoch_by_partition.get(part, 0)
                if epoch < cur_max:
                    STALE_EPOCH_DROPPED.inc()
                    continue
                if epoch > cur_max:
                    max_epoch_by_partition[part] = epoch
                by_merchant[payload["channel"]].append(payload)
                valid_count += 1

            if valid_count == 0:
                if commit_offsets:
                    tps = [
                        TopicPartition(settings.kafka_topic, p, off)
                        for p, off in commit_offsets.items()
                    ]
                    consumer.commit(offsets=tps, asynchronous=False)
                continue

            # Retry applying the batch until Postgres commits cleanly (or shutdown).
            while not stop_event.is_set():
                try:
                    c = ensure_conn()
                    stats = apply_batch(c, by_merchant)
                    EVENTS_APPLIED.inc(stats.applied)
                    EVENTS_SKIPPED.inc(stats.skipped)
                    EVENTS_DUPLICATES.inc(stats.duplicates)
                    # Commit Kafka offsets ONLY AFTER PostgreSQL commit succeeds.
                    tps = [
                        TopicPartition(settings.kafka_topic, p, off)
                        for p, off in commit_offsets.items()
                    ]
                    consumer.commit(offsets=tps, asynchronous=False)
                    break
                except SequenceGapError as exc:
                    SEQUENCE_GAPS.inc()
                    log.error(
                        "sequence gap detected: %s",
                        exc,
                        extra={"merchant_id": exc.merchant_id, "seq": exc.got},
                    )
                    # Seek back to re-read if needed after a pause; do not advance offset.
                    time.sleep(1.0)
                    continue
                except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                    BATCH_ERRORS.inc()
                    log.warning("postgres transient error (reconnecting): %s", exc)
                    try:
                        if conn is not None:
                            conn.close()
                    except Exception:
                        pass
                    conn = None
                    time.sleep(0.5)
                except Exception:
                    BATCH_ERRORS.inc()
                    log.exception("unexpected error applying batch; rolling back and retrying")
                    try:
                        if conn is not None:
                            conn.rollback()
                    except Exception:
                        conn = None
                    time.sleep(0.5)
    finally:
        CONSUMER_READY.set(0)
        log.info("consumer shutting down (%s)", hostname)
        try:
            consumer.close()
        except Exception:
            pass
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        try:
            r_client.close()
        except Exception:
            pass


async def run() -> None:
    settings = Settings.from_env()
    configure_logging("consumer", settings.log_level)

    stop_event = threading.Event()
    async_stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handle_sig() -> None:
        stop_event.set()
        async_stop.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_sig)
        except NotImplementedError:
            pass

    async def check_ready() -> tuple[bool, str]:
        return (not stop_event.is_set()), "ok" if not stop_event.is_set() else "stopping"

    ops = OpsServer(settings.metrics_port, ready_checks={"consumer": check_ready})
    await ops.start()

    log.info("consumer starting (pid=%d, brokers=%s)", os.getpid(), settings.kafka_brokers)
    worker = asyncio.create_task(asyncio.to_thread(consumer_loop, settings, stop_event))
    try:
        await worker
    finally:
        await ops.stop()


if __name__ == "__main__":
    asyncio.run(run())
