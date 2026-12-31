# Incumbent Code Review (`incumbent/` v0.9)

This document reviews the previous team's settlement pipeline (`incumbent/`). It catalogues **26 distinct defects** ranked by severity, maps them to the **3 production incident symptoms** and **3 operational alerts**, and points to **5 executable reproducers** in `tests/reproducers/`.

---

## 1. Root-Cause Mapping to the Production Incident

| Incident symptom | Root-cause defects | Exact sequence of events |
|---|---|---|
| **14 payouts executed twice, minutes apart** | **C1** (`payouts.py:71`), **C2** (`payouts.py:74-77,85-86`), **C3** (`payouts.py:91,111`), **H2** (`payouts.py:93-97`) | A payout triggers a hang-after-commit (`timeout=10` < 25s hang) or `502 bad_gateway`. `send_payout` retries with a **brand-new `uuid4()` Idempotency-Key** (`payouts.py:71`). The bank's idempotency cache cannot match the retry to the first execution, so it moves the money again. During the ~15-minute maintenance window, exponential backoff retries repeatedly until the bank recovers and executes a duplicate minutes later. Separately, when **Redis restarted without persistence**, `payouts:outbox:last_id:{REPLICA}` reset to `0` (`payouts.py:91`), and because the outbox query has **no `WHERE status = 'accepted'` filter** (`payouts.py:94-96`), already-paid payouts were re-read and re-sent with fresh UUIDs. |
| **3 busiest merchants drifted (2 too high, 1 too low)** | **C4** (`session_reader.py:61`), **C5** (`ledger_consumer.py:18,127`), **C6** (`ledger_consumer.py:34-35,57`), **H3** (`ledger_consumer.py:70-89`), **H1** (`session_reader.py:101-103`) | Events for the same merchant were keyed by `event_id` (`session_reader.py:61`), scattering a single merchant across all 12 Kafka partitions, and then dispatched onto a 16-thread pool (`ledger_consumer.py:127`). The busiest merchants had the most concurrent events in flight, so events ran **out of order**: `CAPTURE` arriving before `AUTH` was silently dropped (`:72-74`, balance **too low**); `AUTH_EXPIRY` arriving before `AUTH` was a no-op (`:81-83`), leaving `held` permanently inflated (**too high**); `CAPTURE`/`REFUND` had no open-auth or over-refund checks (`:70-85`). Meanwhile, `mark_processed` committed outside the transaction with its conflict result ignored (`:57`), so redeliveries after the Kafka broker rolling restart **double-applied** credits (**too high**). Finally, dropping all `poss_dup` frames (`session_reader.py:101`) discarded go-back-N resends that had never been seen (**too low**). |
| **9 accepted payouts never sent** | **C7** (`payouts.py:93-97,110-111`), **C8** (`ledger_consumer.py:108`), **C6** (`ledger_consumer.py:57`) | `bigserial` IDs in `payout_outbox` are allocated at `INSERT` time, not at `COMMIT` time. Under 3 replicas × 16 threads, transaction A allocates `id=100` while transaction B allocates `id=101` and commits first. `poll_outbox` reads `WHERE o.id > last_id` (`payouts.py:96`), sees `101`, and advances `last_id = 101` (`:110-111`). When transaction A commits `100` moments later, `100 > 101` is forever false — the payout is permanently skipped. Additionally, `consumer.commit(offset + 1, asynchronous=True)` inside a thread pool (`ledger_consumer.py:108`) could commit offset `N+5` before offset `N` finished, skipping `N` on crash; and `mark_processed` committing outside the transaction (`:57`) could mark an event processed even after its transaction rolled back. |

### Operational Reports Explained

| Ops report | Defects responsible | Mechanism |
|---|---|---|
| **Gateway disconnect storms (hundreds/hour on quiet nights)** | **H4** (`session_reader.py:91-92`), **H5** (`session_reader.py:93-94`), **M1** (`session_reader.py:112`), **C9** (`leader.py:37,47`) | On quiet nights, the gateway sends `TEST_REQUEST` after `1.5 × heartbeat_ms`. The reader answers with a bare `HEARTBEAT` **without echoing `test_req_id`** (`:91-92`), which the gateway ignores (`PROTOCOL.md §2.3`), disconnecting with `heartbeat_timeout` after `2 × heartbeat_ms`. It also sends no proactive heartbeats, runs **blocking synchronous Redis calls** inside the asyncio loop (`:54,:112`), and has broken leadership allowing two replicas to supersede each other in a loop. |
| **Both readers logged `session up` within the same minute** | **C9** (`leader.py:37,47`), **H6** (`session_reader.py:83`, `leader.py:26`), **H7** (no fencing) | `LeaderElector._renew_loop` calls `self.r.pexpire(LOCK_KEY, LOCK_TTL_MS)` **without verifying ownership** (`leader.py:37`), so an old leader extends a new leader's lock. `release()` unconditionally calls `DELETE` (`:47`), deleting whoever holds the lock. Combined with a non-persistent Redis restart wiping the lock key and the absence of any `session_epoch` fencing token, both replicas simultaneously opened gateway sessions. |
| **One payout executor stopped for 40 minutes** | **H8** (`payouts.py:83`), **H9** (`payouts.py:53-57`) | Python operator precedence parses `a == 409 or a == 422 and err != 'account_closed'` as `a == 409 or (a == 422 and err != 'account_closed')`. A `422 account_closed` evaluates to `False`, falling through to the **infinite exponential backoff retry loop** (`:85-86`). Meanwhile the replica holds a **session-level `pg_advisory_lock`** (`:53`) over **PgBouncer transaction pooling** (leaking/mis-routing locks across pooled server backends), stalling that merchant and blocking the single-threaded poller loop for 40 minutes until restart. |

---

## 2. Full Defect Catalogue (Ranked by Severity)

### Critical (Direct money loss, double payment, data loss, or split-brain)

| # | Location | Defect | Trigger / Interleaving | Impact | Fix |
|---|---|---|---|---|---|
| **C1** | `payouts.py:71` | New `uuid.uuid4()` `Idempotency-Key` minted on every attempt | Any retry after a bank commit where response was lost (`502`, timeout, reset) | **Money: double payment** | Derive stable key `f"{payout_id}:g{generation}"`, persisted write-ahead in Postgres before POST. |
| **C2** | `payouts.py:72,74-77,85-86` | `timeout=10` < 25s hang-after-commit; blind retry on `502`, timeout, and post-TTL errors | Bank commits in 0.3–1.5s then hangs 25s or returns `502` | **Money: double payment** | Transition ambiguous outcomes (`502`, timeout, `409 request_in_progress`) to `resolving`; search bank after uncertainty window before bumping `generation`. |
| **C3** | `payouts.py:91,111` | Outbox cursor stored only in non-durable Redis | Redis restart / `FLUSHALL` resets `last_id` to `0` | **Money: mass re-send / double payment** | Never store authoritative cursor in Redis; claim rows in Postgres via `status = 'pending'` + `FOR UPDATE SKIP LOCKED`. |
| **C4** | `session_reader.py:61` | Kafka message keyed by `event_id` instead of `merchant_id` | Any two events for the same merchant hash to different partitions | **Ordering: balance drift** | Key Kafka messages by `merchant_id` (`channel`) so one merchant always maps to one partition. |
| **C5** | `ledger_consumer.py:18,127` | 16-thread pool processes polled Kafka messages concurrently | Message `seq+1` executes before `seq` on the same merchant | **Ordering: balance drift & lost updates** | Process batches in per-merchant sequence order, locking `merchants` rows `FOR UPDATE` in sorted order. |
| **C6** | `ledger_consumer.py:34-35,57` | `mark_processed` runs outside transaction (`autocommit=True`), return value ignored | Redelivery double-applies; crash after `mark_processed` before txn commit loses event | **Money: double apply or silent loss** | Eliminate separate `processed_events` autocommit; guard mutations atomically via `merchants.last_seq` inside the same transaction. |
| **C7** | `payouts.py:93-97,110-111` | `WHERE o.id > last_id` over `bigserial` committed out of order | Tx A gets `id=1`, Tx B gets `id=2` and commits first → cursor advances to `2`, skipping `1` | **Loss: accepted payouts never sent** | Replace cursor polling with `WHERE status = 'pending' ... FOR UPDATE SKIP LOCKED` with expiring lease columns. |
| **C8** | `ledger_consumer.py:108` | Out-of-order `consumer.commit(offset + 1, asynchronous=True)` from worker threads | Thread for offset `105` finishes before thread for `104`; crash loses `104` | **Loss: skipped ledger events** | Commit offsets synchronously (`asynchronous=False`) only after the entire batch transaction commits in Postgres. |
| **C9** | `leader.py:37,47` | Redis lock `pexpire` and `delete` do not check owner identity | Paused leader wakes after TTL expired and extends or deletes the new leader's lock | **Availability / correctness: split-brain** | Use Lua compare-and-expire / compare-and-delete with unique per-instance token; fence with gateway `session_epoch`. |

### High (Protocol violations, silent data corruption, permanent hangs)

| # | Location | Defect | Trigger / Interleaving | Impact | Fix |
|---|---|---|---|---|---|
| **H1** | `session_reader.py:101-103` | Drops **all** frames with `poss_dup: true` | Go-back-N resend of a dropped frame always carries `poss_dup: true` — and `GAP_FILL` always does! | **Loss: permanent channel loss** | Deduplicate strictly by `seq < expected`, ignoring `poss_dup`. |
| **H2** | `payouts.py:93-96` | Outbox query does not filter `WHERE p.status = 'accepted'` | Re-polling after cursor reset or restart re-selects `paid`/`failed`/`rejected` rows | **Money: re-send paid/closed payouts** | Filter `status = 'pending'`. |
| **H3** | `ledger_consumer.py:70-89` | Missing ledger state validation (double capture, capture > auth, over-refund, refund/chargeback of missing capture, negative payout) | Duplicate/invalid events in stream | **Correctness: balance drift** | Track `auths(open)` and `captures(refunded_minor)` and enforce every rule in `ledger_events.py:apply_event`. |
| **H4** | `session_reader.py:91-92` | `TEST_REQUEST` answered without echoing `test_req_id` | Quiet connection triggers `TEST_REQUEST` at `1.5 × hb` → server disconnects at `2 × hb` | **Availability: disconnect storms** | Echo `{"type": "HEARTBEAT", "test_req_id": msg["test_req_id"]}`. |
| **H5** | `session_reader.py:83-94` | No proactive heartbeats or dead-gateway watchdog | Quiet stream or half-open TCP socket | **Availability: silent stalls / disconnects** | Send `HEARTBEAT` every `hb / 2`; close socket after `2 × hb` silence. |
| **H6** | `session_reader.py:107-113` | On sequence gap, requests `RESEND` but **still publishes out-of-order frame and advances `expected` & checkpoint** | Any dropped frame on the wire | **Loss / Ordering: permanently skips missing seqs** | Drop ahead-of-gap frames while `resend_pending=True`; never advance `expected` past missing seqs. |
| **H7** | `session_reader.py` (whole file) | No `session_epoch` fencing token checked on broker or DB | Stale paused leader resumes and publishes alongside new leader | **Correctness: zombie writes** | Record monotonic `session_epoch` in Postgres `reader_fence`, tag all messages, drop stale epochs at consumer. |
| **H8** | `payouts.py:83` | Operator precedence bug & `409` treated as `failed` | `422 account_closed` loops forever; `409 too_many_inflight` / `request_in_progress` wrongly marks payout `failed` | **Availability / Money: 40-min hang or dropped payout** | Explicit `if/elif` matrix; `account_closed` → `failed` (never retry); `too_many_inflight` → retry; `request_in_progress` → resolve. |
| **H9** | `payouts.py:53-57` | Session-level `pg_advisory_lock` behind PgBouncer **transaction pooling** | Lock acquired on backend A, released on backend B (or leaked permanently) | **Availability: deadlock / leaked locks** | Remove session advisory locks; use row-level lease + Redis leased ZSET semaphore. |
| **H10** | `schema.sql:6,18,30,45` | `double precision` major units + `int(amount * 100)` (`payouts.py:70`) | `19.99 * 100 = 1998.9999999999998` → truncated to `1998` (off by 1¢) | **Money: rounding drift** | Use `BIGINT` integer minor units everywhere. |
| **H11** | `ledger_consumer.py:77,88` | `UPDATE platform_fees SET total = ...` with **no initial row / no `INSERT ... ON CONFLICT`**; uses event currency instead of merchant currency; single hot row | First capture for a currency updates 0 rows → fees silently lost | **Correctness & contention** | Store `fees_minor` per merchant row; aggregate with `SUM(fees_minor) GROUP BY currency`. |

### Medium (Reliability, scale, and contract defects)

| # | Location | Defect | Trigger / Impact | Fix |
|---|---|---|---|---|
| **M1** | `session_reader.py:54,67,112` | Blocking sync Redis & `producer.poll` calls inside asyncio loop; checkpoint saved in non-durable Redis **before** broker ack | Blocks heartbeats; Redis wipe resets checkpoint to 0; crash before broker ack loses frames | Load resume from Postgres; replenish credit only on broker delivery ack; use async Redis and background poll thread. |
| **M2** | `session_reader.py:27-31` | Producer uses `acks=1`, `enable.idempotence=False`, `max.in.flight=5`, `retries=10` | Broker leader failover loses or reorders frames | `acks="all"`, `enable.idempotence=True`, `retries=INT_MAX`. |
| **M3** | `session_reader.py:43,86-88` | `reader.read(length)` (may short-read) instead of `readexactly`; swallows `JSONDecodeError` and continues | Split TCP segment or corrupt byte desynchronizes the entire frame stream | Incremental `FrameDecoder` enforcing `readexactly` semantics and max 65,536 bytes; reconnect on protocol error. |
| **M4** | `session_reader.py:104-105` | `GAP_FILL` never updates checkpoint or credit properly (and is ignored by `poss_dup` bug anyway) | Re-requests same notice range on reconnect | Emit `SKIP(seq, end_seq)` to advance Postgres `last_seq`. |
| **M5** | `ledger_consumer.py:101` | Unknown event types raise `ValueError` | New event `LOYALTY_ACCRUAL` crashes consumer loop | Ignore unknown types while still advancing `last_seq`. |
| **M6** | `ledger_consumer.py:111-117` | `balance_as_of` casts `event_time::date <= as_of::date`, ignores `reserve`, uses floats, index lacks `merchant_id` (`schema.sql:20`) | Wrong intraday `as_of` balance, wrong `available`, full scan at scale | Maintain `balance_history` with covering index `(merchant_id, event_time DESC, seq DESC) INCLUDE (settled_minor, held_minor, reserve_minor)`. |
| **M7** | `payouts.py:30-36` | Per-process OAuth token cache with no expiry tracking, no cross-process sharing, no `429 token_rate_limited` handling | Replicas continuously revoke each other's tokens; `raise_for_status()` crashes poller | Coordinated single-token Redis cache with CAS refresh lock and double-checked read. |
| **M8** | `payouts.py:39-48` | Non-atomic fixed-window limiter (`INCR` then `EXPIRE`) using client wall clock | Crash between `INCR` and `EXPIRE` wedges key forever; 2× burst at second boundary; clock skew | Atomic Redis Lua token bucket using `TIME`. |
| **M9** | `payouts.py:94-95` | Reads merchant's **current** `bank_account`/`currency` instead of snapshot at `PAYOUT_REQUEST` | `MERCHANT_CONFIG` update between request and send routes money to the wrong account | Snapshot `account` and `currency` onto `payouts` row in the same transaction as `PAYOUT_REQUEST`. |
| **M10** | `ledger_consumer.py:29-30,55` | New Postgres connection per event + `SET statement_timeout` session state under PgBouncer transaction pooling | Connection churn + leaked/ignored timeouts across pooled clients | Use connection pool and `SET LOCAL` inside transactions (or direct pooling). |
| **M11** | `ledger_consumer.py:59,92` | `PAYOUT_REQUEST` checks `available` by summing `ledger_entries` at `REPEATABLE READ` with no merchant row lock | Write skew allows concurrent payouts to overdraw balance | Lock `merchants` row `FOR UPDATE` and maintain running `settled_minor`. |

### Low / Secondary Observations

- **`schema.sql:13`**: `ledger_entries.merchant_id` FK fails if an event arrives before `MERCHANT_CONFIG` (triggered by **C4**).
- **`session_reader.py:114-116`**: Credit replenished on receipt rather than broker delivery ack, decoupling flow control from downstream durability; also no `tail_probe` for dropped final frame.
- **`session_reader.py:72-73`**: `LOGON_REJECT` (`throttled`) raises an unhandled exception instead of waiting `retry_after_ms`.
- **`payouts.py:108`**: Crash between bank `201` and `UPDATE payouts SET status='paid'` causes re-send on restart (amplified by **C1/C3**).
- **`leader.py:18-19`**: `RENEW_EVERY_S=10` vs `LOCK_TTL_MS=15_000` leaves only 5s headroom (single GC pause loses lock).

---

## 3. Running the Top-5 Executable Reproducers

All five reproducers live in `tests/reproducers/` and run both the extracted incumbent logic (asserting it exhibits the bug) and our fixed implementation (asserting it preserves the invariant):

```bash
docker compose --profile test run --rm tests tests/reproducers -v
```

| Test file | Reproduces |
|---|---|
| `test_r1_double_payment_idem_key.py` | **C1 + C2**: random UUID `Idempotency-Key` + retry on `502` double-pays vs fixed resolves to exactly 1 execution. |
| `test_r2_outbox_skip_and_redis_wipe.py` | **C3 + C7 + H2**: `bigserial` out-of-order commit skips a payout permanently and Redis wipe re-sends paid rows vs fixed `SKIP LOCKED` + `status='pending'`. |
| `test_r3_partition_key_and_thread_pool_drift.py` | **C4 + C5 + H3**: `event_id` partition key scatters merchant and drifts balances vs fixed `merchant_id` key + exact rules. |
| `test_r4_non_atomic_processed_events.py` | **C6**: `mark_processed` outside transaction double-applies on redelivery and loses events on rollback vs fixed atomic `last_seq` guard. |
| `test_r5_reader_poss_dup_and_gap_loss.py` | **H1 + H6 + M4**: dropping `poss_dup` loses resent frames and `GAP_FILL` vs fixed `Sequencer` recovers contiguous `1..N`. |
