"""BOSP/1 session lifecycle, heartbeats, fencing, credit, and broker publishing."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

import redis.asyncio as aioredis
from confluent_kafka import KafkaError
from prometheus_client import Counter, Gauge
from psycopg_pool import AsyncConnectionPool

from services.common.config import Settings
from services.reader.credit import CreditManager
from services.reader.framing import FrameDecoder, FrameProtocolError, encode_frame
from services.reader.leader import LeaderElector
from services.reader.publisher import BrokerPublisher
from services.reader.sequencer import PublishData, PublishSkip, SendResend, Sequencer

log = logging.getLogger("reader.session")

READER_IS_LEADER = Gauge("bosp_reader_is_leader", "1 if this replica holds the session")
READER_EPOCH = Gauge("bosp_reader_session_epoch", "Current BOSP session epoch")
READER_FRAMES_RX = Counter("bosp_reader_frames_received_total", "Frames received from gateway", ["type"])
READER_GAPS = Counter("bosp_reader_gaps_total", "Sequence gaps detected")
READER_DUPS = Counter("bosp_reader_duplicates_dropped_total", "Duplicate frames dropped")
READER_RESENDS = Counter("bosp_reader_resends_total", "RESEND frames sent", ["reason"])
READER_PUBLISH_ERRORS = Counter("bosp_reader_publish_errors_total", "Broker publish delivery errors")
READER_LOGOUTS = Counter("bosp_reader_logouts_total", "Gateway logouts", ["reason"])


async def load_resume_from_pg(pool: AsyncConnectionPool) -> dict[str, int]:
    async with pool.connection() as conn:
        rows = await conn.execute("SELECT merchant_id, last_seq FROM merchants WHERE last_seq > 0")
        data = await rows.fetchall()
    return {str(mid): int(seq) for mid, seq in data}


async def record_fence(pool: AsyncConnectionPool, epoch: int, holder: str) -> bool:
    """Monotonically advance reader_fence.epoch. Returns False if a newer session already fenced us."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            UPDATE reader_fence
            SET epoch = %s, holder = %s, since = now()
            WHERE id = 1 AND epoch < %s
            RETURNING epoch
            """,
            (epoch, holder, epoch),
        )
        row = await cur.fetchone()
    return row is not None


class SessionRunner:
    def __init__(
        self,
        settings: Settings,
        pg_pool: AsyncConnectionPool,
        redis_client: aioredis.Redis,
        elector: LeaderElector,
        publisher: BrokerPublisher,
        stop_event: asyncio.Event,
    ) -> None:
        self.settings = settings
        self.pg = pg_pool
        self.redis = redis_client
        self.elector = elector
        self.publisher = publisher
        self.stop_event = stop_event
        self.connected = False
        self.epoch = 0

    async def run_once(self) -> float:
        """Runs a single BOSP session while leadership is held.

        Returns the recommended backoff seconds before attempting leadership again.
        """
        loop = asyncio.get_running_loop()
        resume = await load_resume_from_pg(self.pg)
        log.info(
            "connecting to gateway %s:%d (resume_channels=%d)",
            self.settings.gateway_host,
            self.settings.gateway_port,
            len(resume),
        )
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(self.settings.gateway_host, self.settings.gateway_port),
            timeout=5.0,
        )
        decoder = FrameDecoder()
        sequencer = Sequencer()
        credit = CreditManager(window=1000, refill_threshold=500, max_db_lag=6000)
        channels: list[str] = []
        session_failed = asyncio.Event()
        superseded = False
        last_sent = time.monotonic()
        last_recv = time.monotonic()
        last_loop_tick = time.monotonic()
        write_lock = asyncio.Lock()
        send_count_since_stats = 0
        acked_count = 0

        async def send_frame(obj: dict[str, Any]) -> None:
            nonlocal last_sent
            raw = encode_frame(obj)
            async with write_lock:
                writer.write(raw)
                await writer.drain()
                last_sent = time.monotonic()

        async def read_next_frame(timeout_s: float) -> dict[str, Any] | None:
            while True:
                chunk = await asyncio.wait_for(reader.read(65_536), timeout=timeout_s)
                if not chunk:
                    return None
                frames = decoder.feed(chunk)
                if frames:
                    return frames[0]
                # unreachable unless partial frame; continue reading

        try:
            # 1. LOGON handshake
            await send_frame(
                {
                    "type": "LOGON",
                    "client_id": self.settings.gateway_client_id,
                    "secret": self.settings.gateway_secret,
                    "resume": resume,
                }
            )
            # Read until we get LOGON_ACK / LOGON_REJECT (handle coalesced frames carefully)
            pending_frames: list[dict[str, Any]] = []
            deadline = time.monotonic() + 5.0
            while not pending_frames:
                remaining = max(0.1, deadline - time.monotonic())
                chunk = await asyncio.wait_for(reader.read(65_536), timeout=remaining)
                if not chunk:
                    raise ConnectionError("gateway closed during LOGON")
                pending_frames = decoder.feed(chunk)
            ack = pending_frames.pop(0)
            if ack["type"] == "LOGON_REJECT":
                reason = ack.get("reason", "unknown")
                retry_ms = int(ack.get("retry_after_ms", 1000))
                log.warning("LOGON rejected: %s (retry_after_ms=%d)", reason, retry_ms)
                return max(0.5, retry_ms / 1000.0)
            if ack["type"] != "LOGON_ACK":
                raise RuntimeError(f"unexpected logon response: {ack}")

            epoch = int(ack["session_epoch"])
            hb_s = int(ack["heartbeat_ms"]) / 1000.0
            channels = list(ack["channels"])
            max_credit = int(ack.get("max_outstanding_credit", 10_000))
            self.epoch = epoch

            # 2. Record fencing token atomically in PostgreSQL before publishing anything.
            if not await record_fence(self.pg, epoch, self.elector.hostname):
                log.warning("fence rejected epoch=%d (newer leader exists); stepping down", epoch)
                superseded = True
                return 2.0

            READER_IS_LEADER.set(1)
            READER_EPOCH.set(epoch)
            self.connected = True
            now = time.monotonic()
            sequencer.reset(channels, resume, now)
            credit = CreditManager(
                window=min(1000, max_credit),
                refill_threshold=min(500, max_credit // 2),
                max_outstanding=max_credit,
                max_db_lag=6000,
            )
            credit.reset_session(channels, resume)
            last_recv = now
            last_loop_tick = now
            log.info(
                "session up",
                extra={"session_epoch": epoch, "holder": self.elector.hostname},
            )

            # 3. Initial credit grant
            init_grants = credit.compute_grants(channels, set())
            if init_grants:
                async with write_lock:
                    for ch, n in init_grants:
                        writer.write(encode_frame({"type": "CREDIT", "channel": ch, "n": n}))
                    await writer.drain()
                    last_sent = time.monotonic()

            publish_error_seen = False

            def on_broker_ack(ch: str, end_seq: int, err: KafkaError | None) -> None:
                nonlocal publish_error_seen, acked_count
                credit.on_broker_ack(ch, end_seq)
                if err is not None:
                    READER_PUBLISH_ERRORS.inc()
                    log.error(
                        "broker delivery error on %s seq<=%d: %s",
                        ch,
                        end_seq,
                        err,
                        extra={"channel": ch, "session_epoch": epoch},
                    )
                    publish_error_seen = True
                    session_failed.set()
                else:
                    acked_count += 1

            async def handle_frame(msg: dict[str, Any]) -> None:
                nonlocal last_recv, superseded, send_count_since_stats
                t = msg["type"]
                now_f = time.monotonic()
                last_recv = now_f
                READER_FRAMES_RX.labels(type=t).inc()

                if t == "TEST_REQUEST":
                    req_id = msg.get("test_req_id")
                    log.debug("echoing TEST_REQUEST %s", req_id, extra={"session_epoch": epoch})
                    await send_frame({"type": "HEARTBEAT", "test_req_id": req_id})
                    return
                if t == "HEARTBEAT":
                    return
                if t == "LOGOUT":
                    reason = msg.get("reason", "unknown")
                    READER_LOGOUTS.labels(reason=reason).inc()
                    log.warning(
                        "gateway LOGOUT: %s",
                        reason,
                        extra={"session_epoch": epoch, "reason": reason},
                    )
                    if reason == "superseded":
                        superseded = True
                    session_failed.set()
                    return
                if t in ("DATA", "NOTICE", "GAP_FILL"):
                    ch = msg["channel"]
                    credit.on_frame_received(ch)
                    if not self.elector.is_valid():
                        log.warning(
                            "leader lease no longer valid; dropping frame and aborting session",
                            extra={"session_epoch": epoch, "channel": ch},
                        )
                        session_failed.set()
                        return
                    actions = sequencer.on_frame(msg, now_f)
                    for act in actions:
                        if isinstance(act, PublishData):
                            credit.on_published(act.channel)
                            await self.publisher.publish(
                                channel=act.channel,
                                payload={
                                    "kind": "DATA",
                                    "channel": act.channel,
                                    "seq": act.seq,
                                    "end_seq": act.seq,
                                    "epoch": epoch,
                                    "event": act.event,
                                },
                                end_seq=act.seq,
                                loop=loop,
                                on_ack=on_broker_ack,
                            )
                            send_count_since_stats += 1
                        elif isinstance(act, PublishSkip):
                            credit.on_published(act.channel)
                            await self.publisher.publish(
                                channel=act.channel,
                                payload={
                                    "kind": "SKIP",
                                    "channel": act.channel,
                                    "seq": act.seq,
                                    "end_seq": act.end_seq,
                                    "epoch": epoch,
                                },
                                end_seq=act.end_seq,
                                loop=loop,
                                on_ack=on_broker_ack,
                            )
                            send_count_since_stats += 1
                        elif isinstance(act, SendResend):
                            READER_GAPS.inc() if act.reason == "gap" else None
                            READER_RESENDS.labels(reason=act.reason).inc()
                            log.debug(
                                "sending RESEND %s from=%d (%s)",
                                act.channel,
                                act.from_seq,
                                act.reason,
                                extra={"channel": act.channel, "session_epoch": epoch},
                            )
                            await send_frame(
                                {"type": "RESEND", "channel": act.channel, "from_seq": act.from_seq}
                            )

            async def recv_loop() -> None:
                for pf in pending_frames:
                    if session_failed.is_set() or self.stop_event.is_set():
                        return
                    await handle_frame(pf)
                while not session_failed.is_set() and not self.stop_event.is_set():
                    try:
                        chunk = await asyncio.wait_for(reader.read(65_536), timeout=0.5)
                    except TimeoutError:
                        continue
                    if not chunk:
                        log.warning("gateway closed TCP connection", extra={"session_epoch": epoch})
                        session_failed.set()
                        return
                    frames = decoder.feed(chunk)
                    for fr in frames:
                        if session_failed.is_set() or self.stop_event.is_set():
                            return
                        await handle_frame(fr)

            async def watchdog_and_control() -> None:
                nonlocal last_loop_tick, last_sent
                prev_dups = 0
                while not session_failed.is_set() and not self.stop_event.is_set():
                    await asyncio.sleep(0.15)
                    now_t = time.monotonic()
                    loop_gap = now_t - last_loop_tick
                    last_loop_tick = now_t

                    # Detect process pause (e.g. SIGSTOP) immediately on wake.
                    if loop_gap > hb_s * 1.5:
                        log.warning(
                            "event loop stall detected (%.2fs); aborting session",
                            loop_gap,
                            extra={"session_epoch": epoch},
                        )
                        session_failed.set()
                        return
                    if self.elector.lost_event.is_set() or not self.elector.is_valid():
                        log.warning("leadership lost; aborting session", extra={"session_epoch": epoch})
                        session_failed.set()
                        return
                    if (now_t - last_recv) >= (2.0 * hb_s):
                        log.warning(
                            "gateway silent for %.2fs; treating as dead",
                            now_t - last_recv,
                            extra={"session_epoch": epoch},
                        )
                        session_failed.set()
                        return

                    # Sync duplicate counter to Prometheus
                    dups = sequencer.duplicates_dropped
                    if dups > prev_dups:
                        READER_DUPS.inc(dups - prev_dups)
                        prev_dups = dups

                    # Sequencer tick: lost resends + tail-loss probes
                    ticks = sequencer.on_tick(
                        now_t,
                        credit.channels_with_credit(),
                        resend_timeout_s=1.2,
                        tail_probe_s=3.5,
                        max_probes=40,
                    )
                    grants = credit.compute_grants(channels, sequencer.resend_pending_channels())

                    to_send: list[bytes] = []
                    for act in ticks:
                        READER_RESENDS.labels(reason=act.reason).inc()
                        to_send.append(
                            encode_frame(
                                {"type": "RESEND", "channel": act.channel, "from_seq": act.from_seq}
                            )
                        )
                    for ch, n in grants:
                        to_send.append(encode_frame({"type": "CREDIT", "channel": ch, "n": n}))
                    if not to_send and (now_t - last_sent) >= (hb_s * 0.45):
                        to_send.append(encode_frame({"type": "HEARTBEAT"}))

                    if to_send:
                        async with write_lock:
                            writer.write(b"".join(to_send))
                            await writer.drain()
                            last_sent = time.monotonic()

            async def lag_and_stats_loop() -> None:
                while not session_failed.is_set() and not self.stop_event.is_set():
                    await asyncio.sleep(1.0)
                    try:
                        applied = await load_resume_from_pg(self.pg)
                        credit.update_db_applied(applied)
                    except Exception as exc:
                        log.warning("lag poll failed: %s", exc)
                    try:
                        stats = {
                            "holder": self.elector.hostname,
                            "identity": self.elector.identity,
                            "session_epoch": epoch,
                            "updated_at": time.time(),
                            "channels": len(channels),
                            "gaps_detected": sequencer.gaps_detected,
                            "duplicates_dropped": sequencer.duplicates_dropped,
                            "resends_requested": sequencer.resends_requested,
                            "lost_resends_retried": sequencer.lost_resends_retried,
                            "tail_probes_sent": sequencer.tail_probes_sent,
                            "acked_count": acked_count,
                            "expected_total": sum(st.expected - 1 for st in sequencer.channels.values()),
                            "acked_total": sum(credit.acked_seq.values()),
                        }
                        await self.redis.set("ops:reader:stats", json.dumps(stats), ex=15)
                    except Exception:
                        pass

            tasks = [
                asyncio.create_task(recv_loop(), name="bosp-recv"),
                asyncio.create_task(watchdog_and_control(), name="bosp-watchdog"),
                asyncio.create_task(lag_and_stats_loop(), name="bosp-stats"),
                asyncio.create_task(self.elector.lost_event.wait(), name="bosp-leader-lost"),
                asyncio.create_task(session_failed.wait(), name="bosp-session-failed"),
                asyncio.create_task(self.stop_event.wait(), name="bosp-stop"),
            ]
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for t in pending:
                t.cancel()
            for t in done:
                exc = t.exception()
                if exc is not None and not isinstance(exc, asyncio.CancelledError):
                    raise exc

            if self.stop_event.is_set():
                try:
                    await asyncio.wait_for(send_frame({"type": "LOGOUT"}), timeout=1.0)
                except Exception:
                    pass
            if publish_error_seen:
                log.warning("session ended due to broker delivery error", extra={"session_epoch": epoch})
            return 2.0 if superseded else 0.3

        except FrameProtocolError as exc:
            log.warning("protocol error: %s; reconnecting", exc)
            return 0.5
        finally:
            self.connected = False
            READER_IS_LEADER.set(0)
            decoder.reset()
            try:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
            except Exception:
                pass
            # Flush queued broker messages before returning so nothing in-flight is lost.
            if not self.elector.lost_event.is_set():
                await asyncio.to_thread(self.publisher.flush, 3.0)
