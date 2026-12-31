"""Idempotent, ordered Kafka/Redpanda producer with non-blocking delivery callbacks."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from collections.abc import Callable
from typing import Any

from confluent_kafka import KafkaError, Producer

log = logging.getLogger("reader.publisher")

AckCallback = Callable[[str, int, KafkaError | None], None]


class BrokerPublisher:
    def __init__(self, brokers: str, topic: str) -> None:
        self.brokers = brokers
        self.topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": brokers,
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 5,
                "batch.num.messages": 2000,
                "queue.buffering.max.messages": 200_000,
                "queue.buffering.max.kbytes": 262_144,
                "retries": 2_147_483_647,
                "delivery.timeout.ms": 120_000,
                "socket.timeout.ms": 10_000,
                "message.max.bytes": 1_048_576,
            }
        )
        self._stop = threading.Event()
        self._poll_thread = threading.Thread(target=self._poll_loop, daemon=True, name="kafka-poll")
        self._poll_thread.start()

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.02)

    async def publish(
        self,
        *,
        channel: str,
        payload: dict[str, Any],
        end_seq: int,
        loop: asyncio.AbstractEventLoop,
        on_ack: AckCallback,
    ) -> None:
        key = channel.encode("utf-8")
        value = json.dumps(payload, separators=(",", ":")).encode("utf-8")

        def _delivery(err: KafkaError | None, _msg: Any) -> None:
            try:
                loop.call_soon_threadsafe(on_ack, channel, end_seq, err)
            except RuntimeError:
                pass

        while True:
            try:
                self._producer.produce(
                    self.topic,
                    key=key,
                    value=value,
                    on_delivery=_delivery,
                )
                return
            except BufferError:
                # Apply backpressure to the asyncio recv loop instead of dropping frames.
                await asyncio.sleep(0.01)

    def flush(self, timeout_s: float = 5.0) -> int:
        return int(self._producer.flush(timeout_s))

    def close(self) -> None:
        self._stop.set()
        self._producer.flush(5.0)
        self._poll_thread.join(timeout=2.0)
