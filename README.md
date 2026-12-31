# Blue Ocean Backend Assignment v2 — Settlement Stream

A fault-tolerant payments settlement pipeline built in Python 3.12, Redpanda (Kafka API), PostgreSQL 16, Redis 7, and FastAPI. Everything — including the unmodified `harness/` services, automated tests, and verifier — runs in Docker Compose.

## Architecture

```
gateway (BOSP/1 :7100)
   │  TCP length-prefixed JSON, per-channel seq, credit-based backpressure
   ▼
reader ×2 (active/standby, Redis lease + gateway session_epoch fence)
   │  idempotent producer, acks=all, key=merchant_id, credit replenished on ack
   ▼
Redpanda (ledger-events, 32 partitions, lz4, 72h retention)
   │  cooperative-sticky consumer group, offsets committed AFTER Postgres commit
   ▼
consumer ×4 (separate processes, batched READ COMMITTED + sorted FOR UPDATE + last_seq guard)
   ▼
PostgreSQL 16 (BIGINT minor units, per-merchant fees_minor, balance_history covering index,
               payouts table as transactional outbox)
   │  FOR UPDATE SKIP LOCKED + 25s lease + write-ahead idem_key + ambiguity resolution
   ▼
payouts ×2 (shared Redis OAuth token, Lua token-bucket rate limit, ZSET per-account semaphore)
   │
   ▼
bank (:7200)

Read & Ops API (FastAPI :8080) ──▶ PostgreSQL + Redis (read-only ops stats)
```

### Broker Choice: Redpanda

Chosen over Kafka (KRaft), RabbitMQ, NATS JetStream, and Redis Streams:
- **Strict per-key ordering** via Kafka partitions keyed by `merchant_id` (`channel`).
- **Idempotent producer + `acks=all` + `cooperative-sticky` rebalance** give clean at-least-once delivery across broker restarts and consumer scale-out.
- **Fast single-binary startup** (~4 s vs ~30 s for JVM Kafka), keeping clean-machine startup well under the 10-minute requirement and fitting comfortably in Docker Desktop RAM on arm64.
- **Redis Streams excluded** because Redis must be treated as non-durable (wiped mid-run).

## Prerequisites

- **Docker Desktop** (tested on macOS Apple Silicon `arm64`, Docker `29.10.2`, Compose `v5.8.1`). Recommended allocation: 6–8 CPUs, 10 GB RAM (total stack ~7.5 GB).
- **Free host ports:** `7100`, `7101`, `7200`, `8080`, `5432`, `19092`.
- No host Python, Postgres, Redis, or Kafka installation is required.

## Quick Start (One Command)

```bash
docker compose up --build -d
```

This automatically brings up the unmodified `harness/` services (`gateway`, `bank`), `postgres`, `redis` (configured `--save "" --appendonly no`), `redpanda`, one-shot `topic-init` and `migrate`, `reader`×2, `consumer`×4, `payouts`×2, and `api` on `http://localhost:8080`. No manual steps or `.env` file are required.

To start a completely clean run (restarting gateway, bank, broker, and database together):

```bash
docker compose down -v && docker compose up --build -d
```

### Common Commands (`Makefile`)

| Goal | Command |
|---|---|
| Watch backlog live | `make watch` |
| Run verifier (`verify.py check`) | `make verify` |
| Run all unit, integration & reproducer tests | `make test` |
| Run only Part C incumbent reproducers | `docker compose --profile test run --no-deps --rm tests tests/reproducers -v` |
| Run ruff lint check | `docker compose --profile test run --no-deps --rm --entrypoint ruff tests check --no-cache services tests` |
| Run fault-injection suite (§5.4) | `./scripts/faults.sh all` (or individual subcommands) |
| Full E2E with fault injection | `./scripts/e2e.sh --with-faults` |
| Scale services | `docker compose up -d --scale consumer=6 --scale payouts=3 --scale reader=2 --no-recreate` |
| Package submission zip | `make dist` |

You can override harness knobs inline:

```bash
GATEWAY_RATE=3000 GATEWAY_EVENTS_PER_CHANNEL=10000 docker compose up --build -d
```

## Scaling Each Service

No service uses `container_name` or publishes conflicting host ports, so horizontal scaling works out of the box:

- **Ledger consumers (`consumer`):** scale up to the partition count (32 locally; 512 in `DESIGN.md`). `cooperative-sticky` rebalances without stopping unaffected partitions.
- **Payout executors (`payouts`):** scale freely; claiming uses `FOR UPDATE SKIP LOCKED`, while Redis coordinates the single OAuth token, POST/search rate limits, and 2-in-flight/account cap.
- **Session readers (`reader`):** scale ≥ 2 for active/standby HA (one active session per `client_id`). Scaling beyond 25 k frames/s via multiple `client_id`s is covered in `DESIGN.md §4`.
- **Read API (`api`):** stateless behind Docker DNS / load balancer (2 uvicorn workers per container).

## Observability & Endpoints

- **Contract API (`:8080`):**
  - `GET /v1/merchants/{merchant_id}/balance`
  - `GET /v1/merchants/{merchant_id}/balance?as_of=<ISO-8601 UTC>`
  - `GET /v1/platform/balances`
  - `GET /v1/payouts/{payout_id}`
- **Operator & Health:**
  - `GET /v1/ops/status` — active session holder/epoch/since, reader gap/resend/duplicate/tail-probe counters, broker lag per partition, payouts grouped by `(status, phase)` (including `resolving`), and bank attempt counts by outcome/HTTP status.
  - `GET /healthz`, `GET /readyz` (live Postgres/migration/Redis checks), `GET /metrics` (Prometheus exposition format on `:8080` for `api` and `:9100` for `reader`, `consumer`, `payouts`).
- **Structured JSON logs:** emit `ts`, `level`, `service`, `host`, `pid`, `msg`, plus correlation fields (`event_id`, `payout_id`, `merchant_id`, `session_epoch`, `channel`, `reason`).

## Deliverables

- [`DESIGN.md`](DESIGN.md) — Part B: production-scale design with math (3 B rows, 30 k/s peak, 1.5 M month-end payouts, failure modes, tradeoffs).
- [`REVIEW.md`](REVIEW.md) — Part C: 26 defects in `incumbent/` ranked by severity, root-cause mapping for all 3 incident symptoms + 3 ops reports, and links to the 5 executable reproducers.
- [`AI-USAGE.md`](AI-USAGE.md) — tools used and 3 concrete mistakes caught and fixed.
- [`scripts/faults.sh`](scripts/faults.sh) — reproduces §5.4 faults against the running Compose stack.
- [`tests/`](tests/) — unit, integration (real Postgres/Redis), and Part C reproducers.

## Verification Results

### 1. Automated Test Suite (in Docker)

- `docker compose --profile test run --no-deps --rm tests`: **39 passed, 0 failed** (unit tests for framing/sequencer/rules parity across 40,000 events/outcome matrix; real-Postgres/Redis integration tests for concurrent redelivery, token bucket, per-account semaphore, and ambiguity resolution; and all 5 Part C incumbent reproducers).
- `ruff check --no-cache services tests`: **exit 0** (0 errors).

### 2. Full Fault-Injection E2E Run (Chaos + Shrunken Bank Windows)

Parameters: `GATEWAY_EVENTS_PER_CHANNEL=1000` (200,000 frames), `GATEWAY_RATE=1000` (4× bursts, full chaos), `BANK_IDEMPOTENCY_TTL_S=20`, `BANK_OUTAGE_FIRST_S=30`, `BANK_OUTAGE_EVERY_S=90`, `BANK_OUTAGE_LEN_S=30`, plus all 7 faults executed mid-stream (`leader-kill`, `redis-flush`, `consumer-kill-and-scale` to 6, `executor-kill`, `broker-restart`, `pg-restart`, and 45 s `SIGSTOP` `leader-pause`).

| Check | Result |
|---|---|
| Leader `kill -9` failover | **PASS — 5 s** (epoch `1798718192 → 1798718193`, target < 15 s) |
| Leader `SIGSTOP` 45 s + `SIGCONT` | **PASS — ~6 s takeover** (epoch `1798718194 → 1798718195`), old leader fenced on wake |
| Reader chaos recovery | **174 gaps detected, 174 resends, 81 dups dropped** — 200,000/200,000 drained |
| Payouts (769 total) | **405 paid, 6 failed (`account_closed`), 358 rejected** — **0 double payments** |
| Bank stats | `posts: 454, executed: 405, rejected_429: 0, rejected_409_inflight: 0, invalid_token: 0, outage_503: 28, fail_before_commit: 15, fail_after_commit: 19, hang_after_commit: 5, tokens_issued: 5` (all 24 ambiguous commits resolved via search) |
| `as_of` latency over HTTP | **p50 0.4 ms, p99 0.9 ms** (600 queries, target < 50 ms) |
| `verify.py check` | **`drain PASS` · `balance PASS` · `platform PASS` · `as_of PASS` · `payout_status PASS` · `bank PASS` → `RESULT: PASS`** |

### 3. Fast Smoke Run (Default Bank Chaos, Mid-Run PG + Redis Recreate)

- `200 × 500 = 100,000 frames` (`GATEWAY_RATE=0`): `RESULT: PASS` (`196 paid, 4 failed, 200 rejected`, `tokens_issued: 1`, `invalid_token: 0`, `rejected_409_inflight: 0`, `as_of` p50 `0.4 ms` / p99 `0.5 ms`).

## Built vs Deferred

**Built:**
- Full BOSP/1 session reader (framing, sequencer, duplicates regardless of `poss_dup`, `GAP_FILL`, lost-resend retry, idle tail-loss probes, `TEST_REQUEST` id echo, proactive heartbeats, credit-on-broker-ack + DB-lag pause, Redis CAS leader election, Postgres `session_epoch` fencing).
- Redpanda topic init + idempotent `acks=all` producer + 4-process `cooperative-sticky` consumer group with batched `READ COMMITTED` `UNNEST` writes, sorted `FOR UPDATE`, `last_seq` guard, and per-merchant `fees_minor`.
- Payout executor ×2 with transactional outbox (`payouts`), `SKIP LOCKED` + lease recovery, write-ahead idempotency keys, coordinated single OAuth token, Lua token-bucket rate limiters, ZSET per-account semaphore, full `BANK-API.md` outcome matrix, and ambiguity resolution via `GET /v1/payouts?reference=`.
- FastAPI read API with covering index for `as_of`, `/v1/ops/status`, `/healthz`, `/readyz`, `/metrics`, JSON logging.
- 39 automated tests (unit, real-Postgres/Redis integration, 5 Part C reproducers), `ruff` clean, `scripts/faults.sh`, `scripts/e2e.sh`, `REVIEW.md`, `DESIGN.md`, `AI-USAGE.md`.

**Deferred (and why):**
- **Multi-`client_id` gateway sharding (up to 16 sessions):** not needed for the single-session harness; design is specified in `DESIGN.md §4`.
- **Monthly partitioning + cold archival for `balance_history`:** unnecessary at 500 k–2 M rows; covering index already achieves sub-millisecond p99. Full 3 B-row partitioning design is in `DESIGN.md §5`.
- **Same-key idempotent retry optimization during ambiguity window:** prioritized the conservative search-after-window path to guarantee zero double payments; documented as Tradeoff #3 in `DESIGN.md §9`.
- **Grafana / Prometheus Compose services:** `/metrics` and `/v1/ops/status` expose all required operator signals without bloating Docker Desktop memory.
- **2 M-frame @ 3,000/s benchmark:** default harness run (500 k) + chaos/fault runs were prioritized within the 6-hour time box; see honest limitations below.

## Known Limitations

- Single-node Redpanda (`RF=1`) locally; production uses `RF=3` + `min.insync.replicas=2` (`DESIGN.md §1`).
- In `services/consumer/apply.py`, a genuinely corrupt payload or unrecoverable sequence gap halts offset commit on its partition and logs `ERROR` rather than silently skipping money-moving sequence numbers.
- If a bank call stalls *longer* than `min_absent_age_s` (18 s) before committing, the resolver could bump `generation` and double-pay (`DESIGN.md §7` covers detection via `DOUBLE_PAYMENT_DETECTED` alert).
- `services/reader/session.py` probes idle channels with credit every 3.5 s to detect tail loss; after the gateway finishes, this generates harmless zero-byte-response `RESEND` probes (no frames written, no credit consumed).

## Time Spent (Honest Breakdown)

| Area | Time |
|---|---|
| Reading brief, protocols, harness, incumbent; design & plan | ~0:45 |
| Docker Desktop infra, migrations, common libs | ~0:25 |
| Session reader (framing, sequencer, credit, leader, session) | ~0:45 |
| Ledger consumer & FastAPI read/ops API | ~0:40 |
| Payout executor (OAuth, limiters, outcome matrix, ambiguity protocol) | ~0:45 |
| Unit, integration & E2E debugging / lint polish | ~0:45 |
| `REVIEW.md` + 5 executable reproducers | ~0:45 |
| `DESIGN.md` | ~0:30 |
| Fault-injection verification, `README.md`, `AI-USAGE.md` | ~0:30 |
| **Total** | **~5:50** |
