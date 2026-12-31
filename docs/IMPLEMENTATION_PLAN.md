# Settlement Stream: Implementation Plan

> [!IMPORTANT]
> **The time box is 6 hours, and the clock started at 16:00 when the email arrived** (about 30 min used for reading). This plan is ordered so that **correctness → payouts → REVIEW → DESIGN → observability**, which matches the grading weights (A=40, B=20, C=20) and the brief's tie-breakers ("correctness beats throughput, payout path beats observability"). Anything cut gets written down in `README.md → Deferred`.

---

## 1. What I read and what matters

| Source | Key takeaways that drive the design |
|---|---|
| `ASSIGNMENT.md` | One double payment caps A-correctness at 10/30. Part C ≥ 12/20 is mandatory. Pipeline gets events **only via BOSP**; never call bank `/_admin`. Redis may be wiped at any time. |
| `PROTOCOL.md` + `gateway.py` | Length-prefixed JSON; per-channel seq; **go-back-N resend**; resent frames carry `poss_dup:true` *even if we never received them*; `GAP_FILL` is always `poss_dup:true`; wire dups can be `poss_dup:false`; drops don't consume credit; a LOGON supersedes the old session; `session_epoch` is strictly increasing (**a free, gateway-issued fencing token**). **Tail loss**: if the last frame of a channel is dropped, nothing ever reveals the gap, so we need an idle-channel resend probe. |
| `BANK-API.md` + `bank.py` | **20 POST/s** (harness default; 50 in prod), 10 search/s, 2 in-flight per account, one token per client (new token revokes old; ≤1 issue / 5 s). Commit happens 0.3–1.5 s after receipt; **hangs (25 s) and 502s happen after commit**; `503 maintenance` happens before idempotency registration; idempotency TTL 120 s < 150 s maintenance; search lags 3 s and `reference` is not unique. |
| `verify.py` | Checks `last_seq` drain, balances, platform fees, `as_of` (including a pre-history timestamp → zeros), payout terminal status, and the bank ledger (exactly one execution per paid payout, correct account/amount/currency). |
| `incumbent/` | 20+ defects. The root-cause set is mapped in §6. |

---

## 2. Architecture

```mermaid
flowchart LR
  GW["gateway :7100 (BOSP)"] -->|TCP, credit| R1["reader A (leader)"]
  GW -.superseded.-> R2["reader B (standby)"]
  R1 -->|"idempotent producer, acks=all, key=merchant_id"| RP[("Redpanda: ledger-events, 32 partitions")]
  RP --> C1["consumer x4+ (consumer group)"]
  C1 -->|"1 txn per batch, seq guard"| PG[("PostgreSQL 16")]
  PG -->|"payouts table = outbox, SKIP LOCKED lease"| PX["payout-executor x2+"]
  PX -->|"stable idem key, ambiguity protocol"| BANK["bank :7200"]
  API["read API (FastAPI) :8080"] --> PG
  R1 & R2 & PX <-->|"leader lock, token cache, rate limiter, account semaphore (all rebuildable)"| RD[("Redis")]
```

### Technology choices (to be justified in README / DESIGN)

| Concern | Choice | Why |
|---|---|---|
| Broker | **Redpanda** (Kafka API), single node locally | Per-key ordering through partitions, idempotent producer, consumer groups with cooperative rebalance, fast single-binary startup (well under the 10 min budget). Redis Streams is excluded because Redis must be treated as non-durable. |
| Kafka client | `confluent-kafka` | Mature idempotent producer, delivery callbacks for per-channel ack watermarks. |
| PostgreSQL | 16, `psycopg[binary,pool]` v3 (async), **no PgBouncer** locally | Direct pool, so session features (advisory locks, `SET`) are safe. DESIGN discusses transaction pooling and what it forbids. |
| Redis | `redis-py` asyncio + Lua scripts | Atomic CAS lock renew, token bucket, semaphore. |
| HTTP to bank | `httpx` (async) | Explicit timeouts, easy to mock in tests (`MockTransport`). |
| Read API | FastAPI + uvicorn | Simple, typed. |
| Metrics / logs | `prometheus_client`, JSON logs via stdlib `logging` formatter | Each service exposes `/metrics`, `/healthz`, `/readyz`. |
| Quality | `ruff` (lint + format), `mypy --strict` on the pure modules, `pytest`, `pytest-asyncio` | Coding standard: typed, small modules, functional core / imperative shell. |

**One Docker image, one command per service.** Every service runs from the same `Dockerfile` with a different `command:`. **Everything runs in Docker Desktop**: no host Python, Postgres, Redis or Kafka is needed, and even the verifier, tests and fault scripts can run in containers. See §8.

---

## 3. Delivery semantics, hop by hop (decided before coding)

| Hop | Semantics | Mechanism, and when it is written |
|---|---|---|
| gateway → reader | at-least-once | Per-channel sequencer: dedup `seq ≤ expected-1`, gap → `RESEND`, lost-resend timer, idle-tail probe. `LOGON.resume` = highest seq **acked by the broker** (same process) or **applied in Postgres** (new leader). |
| reader → broker | at-least-once, ordered per channel | `enable.idempotence=true`, `acks=all`, `key=merchant_id`. Message = `{kind: DATA|SKIP, channel, seq, end_seq, epoch, event}`. NOTICE and GAP_FILL become `SKIP` so `last_seq` advances. **Credit is replenished only on broker delivery-ack**, so credit = durable buffer space. |
| broker → consumer | at-least-once | Offsets committed **after** the Postgres transaction commits. |
| consumer → PostgreSQL | **effectively once** | `merchants.last_seq` guard in the same txn as the effects: apply only `seq == last_seq + 1`; `seq ≤ last_seq` is a no-op duplicate; `seq > last_seq + 1` is a gap (metric + alert, not applied). Rows are locked `FOR UPDATE` in sorted merchant order (no deadlocks). |
| PostgreSQL → executor → bank | effectively once | The `payouts` row is created in the same txn as the `PAYOUT_REQUEST` effect (the outbox). The idempotency key is `"{payout_id}:g{generation}"`, persisted **before** the HTTP call. The generation is bumped only when a search proves the previous key never committed. |

**Fencing.** The fencing token is the gateway's `session_epoch`. The reader writes it to `reader_fence(epoch)` with `UPDATE … WHERE epoch < :mine` on logon. Every broker message carries the epoch, and consumers drop messages whose epoch is lower than one already seen on that partition. The **real safety net is the seq guard**: channel content is deterministic per `(channel, seq)`, so a zombie leader can only produce duplicates, which are no-ops. A Redis TTL lock alone is insufficient (pause > TTL, Redis wipe, clock drift). It only gives fast, cheap leader selection.

---

## 4. Data model (`services/db/migrations/001_init.sql`)

| Table | Purpose / key points |
|---|---|
| `merchants(merchant_id PK, currency, reserve, bank_account, settled, held, fees_minor, last_seq, updated_at)` | Running balance plus the seq guard. **Platform fees are a per-merchant `fees_minor` column**, so there is no hot row. `/v1/platform/balances` = `SUM(fees_minor) GROUP BY currency`. |
| `auths(event_id PK, merchant_id, amount, open)` / `captures(event_id PK, merchant_id, amount, refunded)` | State needed by the rules. |
| `balance_history(merchant_id, seq, event_time, settled, held, reserve)` with PK `(merchant_id, seq)` and index `(merchant_id, event_time DESC) INCLUDE (settled, held, reserve)` | One row per DATA event. `as_of` = an index-only `LIMIT 1` lookup in O(log n). Written via batched `executemany`/COPY. |
| `payouts(payout_id PK, merchant_id, account, currency, amount, status, phase, generation, idem_key, key_first_sent_at, last_sent_at, attempts, bank_payout_id, reason, next_attempt_at, lease_owner, lease_until, created_at, updated_at)` | `account`/`currency` are **snapshotted at request time**. Public `status` is `pending|paid|failed|rejected`. Internal `phase` is `queued|sending|unknown|resolving`. |
| `payout_attempts(payout_id, idem_key, sent_at, http_status, error, outcome)` | Audit trail, and the evidence base for the ambiguity protocol. |
| `reader_fence(id=1, epoch, holder, since)` | Fencing record and the operator answer to "who holds the session". |

---

## 5. Component designs

### 5.1 Session reader (`services/reader/`)
- **`framing.py`**: incremental decoder (handles split headers and partial frames, enforces max 65,536 bytes, discards partials on disconnect).
- **`sequencer.py`** (pure, no I/O; the most heavily unit-tested file): per-channel state `{expected, resend_from, resend_at, last_frame_at}`, returning actions (`Publish`, `Skip(range)`, `Resend(from)`, `Ignore`). It covers:
  - duplicates, whatever their `poss_dup` flag;
  - gaps, with frames ahead of the gap dropped because go-back-N resends them;
  - `GAP_FILL` partially overlapping `expected`;
  - lost-resend re-request after a timeout;
  - an idle-tail probe (`RESEND from=expected` when a channel is idle > N s with credit outstanding);
  - reset to a resume map on reconnect.
- **`credit.py`**: tracks outstanding credit exactly (decrements per received frame) and grants on broker ack, keeping outstanding ≤ window (2,000) ≤ 10,000. It pauses grants when `acked − applied` exceeds a lag cap. Applied progress is polled from PG every 1 s, so DB backpressure reaches the gateway.
- **`session.py`**: asyncio loop.
  - Proactive HEARTBEAT every `hb/2`, and TEST_REQUEST answered **with the id**.
  - Dead-connection watchdog at 2× hb.
  - Handles `throttled` (retry_after) and `superseded` (step down).
  - The I/O loop never makes a blocking call: producer polling runs in a thread, DB/Redis access is async.
- **`leader.py`**: Redis `SET NX PX 5000`, renewed every 1.5 s with a Lua compare-owner-and-extend. On a failed renew or `superseded`, it cancels the session immediately and backs off. Takeover after `kill -9` takes ≤ ~6 s (< 15 s).

### 5.2 Ledger consumer (`services/consumer/`)
- **`rules.py`** (pure): a faithful port of §4 / `apply_event` over integer minor units, returning the effects. It is tested for parity against `ledger_events.apply_event` (tests only).
- **`apply.py`**: poll up to ~1,000 messages, then group by merchant, all inside **one READ COMMITTED transaction**:
  1. Lock the merchant rows (sorted).
  2. Bulk-load the referenced auths and captures.
  3. Apply in seq order.
  4. Bulk-write history, auth/capture changes and payouts.
  5. Update the merchants.
  6. Commit, **then** commit the offsets.
- Cooperative-sticky rebalance; on revoke, finish and commit the in-flight batch. Scale with `--scale consumer=N`.

### 5.3 Payout executor (`services/payouts/`)
- **Claim**: `UPDATE … WHERE payout_id IN (SELECT … status='pending' AND next_attempt_at<=now() AND lease expired FOR UPDATE SKIP LOCKED LIMIT k) RETURNING …`, with a 60 s lease renewed while a call is outstanding.
- **Write-ahead**: persist `idem_key`, `last_sent_at` and `phase=sending` **before** the POST.
- **Shared limits (Redis, rebuildable)**:
  - token-bucket Lua script for POST (18/s headroom) and search (8/s);
  - per-account ZSET semaphore (max 2, leased entries);
  - shared OAuth token cache with a refresh lock and refresh-only-if-the-token-I-used-is-still-current (avoids revocation storms and respects the 5 s issuance throttle).
- **`outcome.py`** (pure): the full matrix.

| Bank response | Action |
|---|---|
| 201 / 200 replayed | `paid` (store `bank_payout_id`) |
| 422 account_closed | `failed`, never retry |
| 401 | refresh token (shared), retry **same key** |
| 409 too_many_inflight, 429, 503 upstream_unavailable, 503 maintenance | not moved → retry **same key** after backoff / `Retry-After` |
| 409 request_in_progress, 502, timeout, connection reset | **unknown** → ambiguity protocol |
| 422 idempotency_key_reused / invalid_request | **unknown + alert** (bug signal), never blind-retry |

- **Ambiguity protocol (state machine)**:
  - `unknown` while the key age < TTL − margin → retry with the **same key** (replay or single execution).
  - Otherwise → `resolving`: wait until `now ≥ last_sent_at + client_timeout(30 s) + search_lag(3 s) + margin`, then `GET ?reference=`.
    - Found exactly 1 → `paid`.
    - Found > 1 → `paid` + `DOUBLE_PAYMENT` critical alert.
    - Found 0 → `generation += 1`, new key, back to `queued`.
  - This survives maintenance windows longer than the TTL and executor crashes at any point: an expired lease with `phase=sending` is treated as `unknown`.

### 5.4 Read API and ops (`services/api/`)
- The four contract endpoints exactly as specified. `as_of` returns zeros before the first event.
- `GET /v1/ops/status`:
  - session holder, epoch and since;
  - per-channel received/acked/applied lag;
  - resend/gap counters;
  - payouts by status and phase (including `unknown`);
  - bank error classes.
- Broker lag per partition comes from the consumer metrics.
- `/healthz` (process alive) and `/readyz` (PG + Redis + broker reachable, migrations applied).

---

## 6. Part C: incumbent defect catalogue (initial pass; refined in REVIEW.md with exact `file:line`)

**Root-cause mapping (hypothesis to be confirmed with reproducers):**

| Symptom | Defects in combination |
|---|---|
| **14 double payments, "minutes apart"** | `payouts.py:71` mints a **new uuid Idempotency-Key per attempt**. With retry-on-timeout (`timeout=10` < 25 s hang-after-commit) and retry-on-502, plus exponential backoff through the ~15 min maintenance window, the money moves again minutes later. This is amplified by the **Redis outbox cursor (`:91,:111`) being reset on the Redis restart**, while the poll query never filters on `status`, so already-paid rows get re-sent. |
| **3 busiest merchants drifted (2 high, 1 low)** | 1. **`session_reader.py:61` keys Kafka by `event_id`**, so one merchant is spread across 12 partitions. 2. **`ledger_consumer.py:127` uses a 16-thread pool per message**. Together, events of a merchant apply out of order (CAPTURE before AUTH is rejected → too low; AUTH_EXPIRY before AUTH is a no-op → too high). 3. **`mark_processed` is outside the txn, and its result is ignored (`:57`)**, so redelivery after the Kafka rolling restart double-applies, and a crash after the mark loses the event. 4. The rules have no "auth open" / "refund ≤ capture" checks. The busiest merchants have the most concurrent in-flight events. |
| **9 accepted payouts never sent** | The outbox cursor `o.id > last_id` with **bigserial ids committed out of order** (16 threads × 3 replicas) skips rows that commit late. This is compounded by out-of-order async offset commits in the consumer (`:108`) and the `id % REPLICAS` sharding. |
| Disconnect storms | TEST_REQUEST answered **without `test_req_id`** (`:91-92`); no proactive heartbeats; **blocking sync Redis `SET` per frame** inside the asyncio loop; two leaders superseding each other. |
| Two readers "session up" | `leader.py:37` `pexpire` without an owner check (it extends someone else's lock), `release()` deletes others' locks, `is_leader` is never re-checked, the Redis wipe drops the lock, and there is no fencing. |
| Executor stuck 40 min | Operator precedence at `payouts.py:83` sends `account_closed` into **retry forever** while holding a **session advisory lock that is broken under PgBouncer transaction pooling** (`:53-57`). |

**Other defects to document:**
- **Session reader**
  - `reader.read(n)` short reads, with corrupt frames skipped, desynchronise the stream.
  - `poss_dup` frames are dropped (including the go-back-N resends we never received), so events are lost.
  - `GAP_FILL` is never applied because it is always `poss_dup`.
  - On a gap it still publishes and advances the checkpoint, skipping frames.
  - Duplicates with `poss_dup:false` are republished and move the checkpoint backwards.
  - The checkpoint is written before the broker ack.
  - `acks=1`, no idempotence and `max.in.flight=5` allow loss and reordering.
  - Credit is decoupled from durability.
  - Logon reject and throttle are unhandled.
- **Ledger consumer**
  - Floats in major units: the schema uses `double precision`, and `int(amount*100)` truncates.
  - The platform-fee `UPDATE` hits a row that is never inserted, so fees are lost; it is also a hot row and uses the event's currency instead of the merchant's.
  - `PAYOUT_REQUEST` at REPEATABLE READ allows write skew, and there is no `amount > 0` check.
  - Unknown event types raise instead of being ignored (`LOYALTY_ACCRUAL`).
  - `as_of` uses `::date` granularity, lacks a `merchant_id` index, and ignores the reserve.
  - `SET statement_timeout` is session state under transaction pooling.
  - A new connection is opened per event.
  - The ledger FK can fail on out-of-order events.
- **Payouts**
  - Payouts use the *current* bank account and currency, not the snapshot.
  - 409 is treated as `failed`.
  - Per-process tokens revoke each other, and a token-fetch 429 raises and crashes the poller.
  - The fixed-window limiter is non-atomic (INCR + EXPIRE), allows boundary bursts and depends on wall clocks.
  - A crash between the bank success and the `UPDATE` causes a re-send.

**Top-5 reproducers** (`tests/reproducers/`). Each test is parametrised over `incumbent` (marked `xfail(strict=True)`) and `fixed`, against real PG/Redis where relevant:
1. Random idempotency key + retry after a 502 or hang → bank executes twice (fake bank via `httpx.MockTransport` that commits, then errors).
2. Outbox `id > last_id` cursor + out-of-order commit (two real PG txns) → payout never sent; Redis cursor wipe → re-send.
3. `event_id` partition key + thread-pool apply → reordering → balance drift (deterministic hash partitioning over real events).
4. `processed_events` mark outside the txn with its result ignored → double apply on redelivery / loss on crash (real PG).
5. Reader `poss_dup` skip / gap-publish → events lost after RESEND (incumbent handler driven by a scripted frame sequence).

Backups if time allows: the non-owner `pexpire` lock steal, the TEST_REQUEST missing id, and the `account_closed` precedence loop.

---

## 7. Repository layout

```
blueocean-backend-assignment-v2/
├── README.md  DESIGN.md  REVIEW.md  AI-USAGE.md
├── docker-compose.yml          # include: harness/docker-compose.harness.yml
├── Dockerfile  .dockerignore  .env.example  Makefile
├── compose.harness-override.yml   # healthchecks for the (unmodified) harness services
├── compose.dev.yml               # optional: live code sync (docker compose watch)
├── pyproject.toml  requirements.txt  requirements-dev.txt
├── infra/  postgres/postgresql.conf  redpanda/init-topics.sh
├── services/
│   ├── common/   config.py (env dataclass) logging.py metrics.py db.py redis_client.py health.py
│   ├── db/       migrate.py  migrations/001_init.sql
│   ├── reader/   framing.py sequencer.py credit.py leader.py publisher.py session.py main.py
│   ├── consumer/ rules.py apply.py main.py
│   ├── payouts/  bank_client.py token.py limiter.py outcome.py executor.py main.py
│   └── api/      app.py
├── tests/
│   ├── unit/          test_framing, test_sequencer, test_rules_parity, test_outcome_matrix
│   ├── integration/   test_exactly_once_apply (real PG), test_limiter (real Redis), test_executor_vs_bank
│   └── reproducers/   incumbent_extract/ + test_r1..r5
└── scripts/  faults.sh  e2e.sh (up → verify watch → verify check)
```

---

## 8. Docker Desktop runtime (macOS)

> [!NOTE]
> **Detected host:** Apple Silicon (`arm64`), 10 CPU cores, 16 GB RAM. Every image below is multi-arch, so it runs natively on arm64 with no Rosetta emulation. My sandbox could not reach the Docker socket, so check the Docker/Compose versions yourself with the commands in §8.1.

### 8.1 Prerequisites and Docker Desktop settings

| Item | Requirement | How to check / set |
|---|---|---|
| Docker Desktop | ≥ 4.27 (Compose **v2.24+**, needed for `include:` with an override file) | `docker version`, `docker compose version` |
| CPUs | **6–8** of the 10 cores | Settings → Resources → CPU limit |
| Memory | **10 GB** (minimum 8 GB) | Settings → Resources → Memory limit |
| Swap / disk | 2 GB swap, ≥ 20 GB disk image | Settings → Resources |
| File sharing | VirtioFS (the default) | Only used by the optional `compose.dev.yml` |
| Free host ports | 7100, 7101, 7200 (harness), 8080 (API), 19092 (Redpanda, optional), 5432/6379 (optional debug) | `lsof -iTCP -sTCP:LISTEN -P \| grep -E '7100\|7101\|7200\|8080'`. macOS AirPlay uses 5000/7000, which do not clash. |

**No host Python is needed.** The host has Python 3.12, so `verify.py` can also be run directly from the host (stdlib only).

### 8.2 Container inventory

| Service | Image | Replicas | Host port | Memory limit | Healthcheck | Notes |
|---|---|---|---|---|---|---|
| `gateway` | harness `Dockerfile` (unmodified, via `include`) | 1 | 7100, 7101 | 1.5 G | TCP connect to 7101 (from override file) | Env from `.env` (`GATEWAY_*`) |
| `bank` | harness `Dockerfile` | 1 | 7200 | 256 M | `GET /healthz` (override file) | Env `BANK_*` |
| `postgres` | `postgres:16-alpine` | 1 | 5432 (debug only) | 2 G | `pg_isready -U ledger` | Named volume `pgdata`. The official image's `STOPSIGNAL SIGINT` gives a **fast shutdown**, which matches fault #6. |
| `redis` | `redis:7-alpine` | 1 | — | 256 M | `redis-cli ping` | `--save "" --appendonly no` (**deliberately non-durable**) |
| `redpanda` | `redpandadata/redpanda:v24.2.x` | 1 | 19092 (optional) | 1.5 G | `rpk cluster health \| grep -q 'Healthy:.*true'` | `--mode dev-container --smp 2 --memory 1G --overprovisioned`, with internal listener `redpanda:9092` and external `localhost:19092`; named volume `rpdata` |
| `topic-init` | redpanda image (one-shot) | 1 | — | — | exits 0 | `infra/redpanda/init-topics.sh`: create `ledger-events`, 32 partitions, RF 1, if it does not already exist |
| `migrate` | app image (one-shot) | 1 | — | — | exits 0 | `python -m services.db.migrate` (idempotent SQL, guarded by an advisory lock) |
| `reader` | app image | **2** | — | 384 M | `GET :9100/healthz` | `python -m services.reader.main` |
| `consumer` | app image | **4** | — | 384 M | `GET :9100/healthz` | `python -m services.consumer.main` |
| `payouts` | app image | **2** | — | 256 M | `GET :9100/healthz` | `python -m services.payouts.main` |
| `api` | app image | 1 (scalable behind compose DNS) | **8080** | 384 M | `GET :8080/readyz` | uvicorn, 2 workers |
| `verify` *(profile `tools`)* | harness image | one-shot | — | 1 G | — | `python verify.py check --api http://api:8080 --gateway http://gateway:7101 --bank http://bank:7200` |
| `tests` *(profile `test`)* | app image, `test` stage | one-shot | — | 1 G | — | `pytest` against the compose Postgres/Redis (separate `ledger_test` DB) |
| `redpanda-console` *(profile `tools`, optional)* | `redpandadata/console` | 1 | 8081 | 256 M | — | Partition lag UI for the operator |

The total memory budget is about 7.5 GB with default replicas, which fits the 10 GB Docker Desktop allocation. Scaled services expose **no host ports** (only `api` does), and **none sets `container_name`**, so `--scale` always works.

### 8.3 Startup ordering (no manual steps)

```mermaid
flowchart LR
  PG[postgres healthy] --> MIG[migrate completed]
  RP[redpanda healthy] --> TOP[topic-init completed]
  RD[redis healthy] --> RDR[reader x2]
  MIG --> RDR
  TOP --> RDR
  GW[gateway healthy] --> RDR
  MIG --> CON[consumer x4]
  TOP --> CON
  MIG --> PAY[payouts x2]
  RD --> PAY
  BK[bank healthy] --> PAY
  MIG --> API[api]
```

This uses `depends_on` with `condition: service_healthy` and `service_completed_successfully`. App services also retry their connections with backoff, because `depends_on` only gates the *first* start: after a broker, PG or Redis restart, the services must reconnect on their own. Every long-running service has `restart: unless-stopped`.

### 8.4 `Dockerfile` (multi-stage, app image)

| Stage | Contents |
|---|---|
| `base` | `python:3.12-slim-bookworm` with `PYTHONDONTWRITEBYTECODE=1`, `PYTHONUNBUFFERED=1`, `PIP_NO_CACHE_DIR=1` |
| `builder` | `pip wheel -r requirements.txt -w /wheels`. `confluent-kafka` and `psycopg[binary]` ship **manylinux aarch64 wheels**, so no compiler or librdkafka build is needed on Apple Silicon. A BuildKit cache mount on `/root/.cache/pip` speeds up rebuilds. |
| `runtime` | Installs `/wheels`, copies `services/`, creates the non-root user `app` (uid 10001), sets `WORKDIR /app` and `ENTRYPOINT ["python", "-m"]`. Each service's `command:` picks its module. |
| `test` | `FROM runtime`, adds `requirements-dev.txt`, `tests/`, and a **read-only copy of `harness/`** (used only by the rules parity tests) |

> [!IMPORTANT]
> **Signals and PID 1 (this matters for the fault schedule).** Python runs **directly as PID 1** (exec form, no `tini`, no shell wrapper) and installs its own SIGTERM handler for graceful shutdown. That way `docker kill -s KILL` and `docker kill -s STOP` reach the real process. With an init wrapper, a SIGSTOP would freeze only the wrapper while the app kept running, so the "paused leader" scenario would silently not happen. `faults.sh` also offers `docker pause`, which freezes the whole cgroup and is equivalent to SIGSTOP.

**`.dockerignore`:** `.git`, `.venv`, `**/__pycache__`, `*.zip`, `node_modules`, `.pytest_cache`, `.mypy_cache`, `incumbent/` (excluded from the runtime image; reproducers get it through the `test` stage copy).

### 8.5 Compose file structure

```yaml
# docker-compose.yml (outline only, not final code)
name: blueocean
include:
  - path: [harness/docker-compose.harness.yml, compose.harness-override.yml]  # harness untouched

x-app: &app
  image: blueocean/settlement:dev
  build: { context: ., target: runtime }
  env_file: .env
  restart: unless-stopped
  init: false
  stop_grace_period: 10s
  logging: { driver: json-file, options: { max-size: "20m", max-file: "3" } }
  healthcheck:
    test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:9100/healthz', timeout=2)"]
    interval: 5s
    timeout: 3s
    retries: 5

services:
  postgres:   { image: postgres:16-alpine, ... }
  redis:      { image: redis:7-alpine, command: ["redis-server", "--save", "", "--appendonly", "no"] }
  redpanda:   { image: redpandadata/redpanda:v24.2.x, ... }
  topic-init: { ..., restart: "no" }
  migrate:    { <<: *app, command: ["services.db.migrate"], restart: "no" }
  reader:     { <<: *app, command: ["services.reader.main"],   deploy: { replicas: 2 } }
  consumer:   { <<: *app, command: ["services.consumer.main"], deploy: { replicas: 4 } }
  payouts:    { <<: *app, command: ["services.payouts.main"],  deploy: { replicas: 2 } }
  api:        { <<: *app, command: ["services.api.main"], ports: ["8080:8080"] }
  verify:     { profiles: [tools], ... }
  tests:      { profiles: [test], build: { context: ., target: test }, ... }
volumes: { pgdata: {}, rpdata: {} }
```

- **`compose.harness-override.yml`** adds healthchecks to `gateway` and `bank` without editing `harness/`. This is merged through the `include` path list, which needs Compose 2.24+. If the user's Compose is older, the fallback is for the app services to retry gateway/bank connections, with no `service_healthy` dependency on the harness.
- **Postgres tuning** comes from `infra/postgres/postgresql.conf`, mounted read-only:
  - `max_connections=200`
  - `shared_buffers=512MB`
  - `synchronous_commit=on`
  - `wal_compression=on`
  - `checkpoint_timeout=5min`
  - `max_wal_size=2GB`
- **Every service and harness container shares one network,** so service DNS names (`gateway`, `bank`, `postgres`, `redis`, `redpanda`, `api`) are used everywhere. `host.docker.internal` is not needed.
- **Config** goes in `.env` (copied from `.env.example`, committed): DSNs, credentials (dev only), replica-independent tunables, and the harness knobs (`GATEWAY_RATE`, `GATEWAY_EVENTS_PER_CHANNEL`, `BANK_IDEMPOTENCY_TTL_S`, …), so reviewers can override them inline: `GATEWAY_RATE=3000 GATEWAY_EVENTS_PER_CHANNEL=10000 docker compose up`.

### 8.6 Developer commands (documented in README, wrapped in a `Makefile`)

| Goal | Command |
|---|---|
| Start everything (the one required command) | `docker compose up --build` (add `-d` to detach) |
| Clean run (gateway, bank and DB must restart together) | `docker compose down -v && docker compose up --build -d` |
| Watch progress | `docker compose run --rm verify python verify.py watch --api http://api:8080 --gateway http://gateway:7101` |
| Correctness check | `docker compose run --rm verify` (or from the host: `python3 harness/verify.py check`) |
| Scale | `docker compose up -d --scale consumer=6 --scale payouts=3 --scale reader=3` |
| Tests | `docker compose --profile test run --rm tests` |
| Fault injection | `./scripts/faults.sh all` (or individual faults: `leader-kill`, `leader-pause`, `consumer-kill`, `scale-out`, `broker-restart`, `redis-flush`, `pg-restart`, `executor-kill`) |
| Logs for one service | `docker compose logs -f reader` |
| Fast iteration (optional) | `docker compose -f docker-compose.yml -f compose.dev.yml watch`: syncs `services/` and restarts on change |
| Shrunken bank windows | `BANK_IDEMPOTENCY_TTL_S=20 BANK_OUTAGE_FIRST_S=30 BANK_OUTAGE_EVERY_S=90 BANK_OUTAGE_LEN_S=30 docker compose up -d` |

### 8.7 `scripts/faults.sh` mapping to §5.4

| Fault | Docker mechanism |
|---|---|
| Kill the leader with `-9` | Find the leader container from the `reader_fence.holder` hostname (via `GET /v1/ops/status`), then `docker kill -s KILL <id>`. Restart policy revives it as a standby. |
| SIGSTOP leader 45 s | `docker kill -s STOP <id>; sleep 45; docker kill -s CONT <id>` (alternative: `docker pause` / `docker unpause`) |
| Kill a consumer mid-batch, then add 2 consumers | `docker kill -s KILL <consumer-n>`, then `docker compose up -d --scale consumer=6 --no-recreate` |
| Broker restart | `docker compose restart redpanda` |
| Redis wiped | `docker compose restart redis` (no persistence means an empty Redis), or `docker compose exec redis redis-cli FLUSHALL` |
| PostgreSQL fast shutdown | `docker compose restart postgres` (SIGINT = fast) |
| Kill an executor mid-flight / in a maintenance window | `docker kill -s KILL <payouts-n>`, timed against the bank's `/healthz` `maintenance` flag |
| Harsher chaos | Recreate `gateway`/`bank` with env overrides via `docker compose up -d --force-recreate gateway bank`, with a clean DB |

The script uses only `docker` and `docker compose` CLI commands, `curl` and `jq`. A `jq`-free path uses `python3 -c` in case `jq` is not installed.

### 8.8 Packaging the submission
- `make dist` → `git archive --format=zip -o blueocean-submission.zip HEAD`. This contains only tracked files, so there is no `.venv`, volumes or caches.
- **Clean-machine check:** `docker compose down -v --rmi local`, then `time docker compose up --build -d`. Target: all services healthy in **< 3 min** on the M-series Mac (pulls about 600 MB once), well under the 10-minute limit.

---

## 9. Execution timeline (remaining ≈ 5 h 30 m)

| Slot | Milestone | Done when |
|---|---|---|
| 0:30–1:00 | `git init`, skeleton, **Dockerfile (multi-stage), `.dockerignore`, `docker-compose.yml` + harness override, `.env.example`, Makefile**, migrations, common libs | `docker compose up --build` brings every infra container to *healthy*, `migrate` and `topic-init` exit 0, and the clean rebuild takes < 3 min |
| 1:00–1:50 | Reader: framing, sequencer (plus unit tests), heartbeats, credit-on-ack, leader lock, fence | Reader runs against a chaotic gateway with no stalls |
| 1:50–2:40 | Consumer: rules (plus a parity test), batched apply with seq guard, offsets after commit; API | `verify.py check` passes **balances / as_of / platform / drain** with chaos on (`GATEWAY_RATE=0` for fast loops, then the default rate) |
| 2:40–3:40 | Payout executor: token, limiter, semaphore, outcome matrix, ambiguity protocol (plus matrix tests) | **Full `RESULT: PASS`**, also with `BANK_IDEMPOTENCY_TTL_S=20 BANK_OUTAGE_FIRST_S=30 BANK_OUTAGE_EVERY_S=90 BANK_OUTAGE_LEN_S=30` |
| 3:40–4:35 | `REVIEW.md` + 5 reproducers | `pytest tests/reproducers` is green (incumbent xfail strict) |
| 4:35–5:15 | `DESIGN.md` with numbers (partitions, WAL/day, drain maths, failure modes) | All 9 sections answered |
| 5:15–5:45 | `scripts/faults.sh` (leader kill -9, SIGSTOP 45 s, consumer kill, Redis flush, broker restart); one chaos run | PASS under faults |
| 5:45–6:00 | README (run, scale, built vs deferred, time per area), AI-USAGE.md, zip without `.venv` | Submission zip ready |

**Commit after every milestone**, so the history shows the progression.

**Deferred candidates (in order, if time runs short):** Grafana dashboards → multi-`client_id` channel sharding (DESIGN only) → as_of p99 load test at 2 M → reproducers 6+ → throughput tuning beyond 3 k/s.

---

## 10. Verification plan
- **Unit**: sequencer scenarios (gap, lost resend, tail loss, GAP_FILL overlap, `poss_dup:false` dup, reconnect resume), framing split at every byte offset, rules parity over 200 generated channels, payout outcome matrix (every BANK-API row).
- **Integration**: N concurrent appliers redelivering the same batch against real PG → state identical to a single application; Redis limiter with 4 processes stays ≤ limit; executor against the real `bank.py` with shrunken windows → zero doubles.
- **E2E (all in Docker)**: `scripts/e2e.sh` runs `docker compose down -v` → `up --build -d` → wait for healthy → `docker compose run --rm verify`. Then `scripts/faults.sh` reproduces the §5.4 items 1, 2, 3, 5 and 7, followed by another `verify` run.
- **Docker-specific checks**:
  - SIGSTOP really pauses the app process (PID 1);
  - `--scale consumer=6` works with no port or name clashes;
  - restarting redpanda/postgres/redis self-heals with no container restart needed;
  - the build runs natively on arm64 (no `platform:` override).

---

## 11. Assumptions and open questions
1. **Broker = Redpanda.** I can switch to Kafka KRaft, but it starts slower and uses more RAM.
2. Local Redpanda RF=1 (single node); RF=3 + `acks=all` is described in DESIGN.
3. Unknown merchants on `/balance` return 200 with zeros and `last_seq: 0`.
4. Bank POST limit taken from `bank.py` (20/s), not the 50/s in the §2 production table; it is configurable.
5. Docker Desktop has Compose ≥ 2.24. If it is older, harness healthchecks fall back to app-side retries (§8.5).
6. Docker Desktop gets about 10 GB RAM and 6–8 CPUs. With less than 8 GB, the 2 M-frame review run may be memory-starved.
