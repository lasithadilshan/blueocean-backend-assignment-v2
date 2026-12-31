# Production-Scale Design (`DESIGN.md`)

Target production envelope (`ASSIGNMENT.md §2`):
- **60,000 merchants**, Zipf-skewed (top 1% = 600 merchants ≈ 40% of traffic).
- **450 M events/month** baseline (~15 M/day), provisioned for sustained **4,000 events/s** (~345 M/day) and peak **30,000 events/s** for hours.
- **7-year online retention**: ~**3 B rows**, exact `as_of` balance in **< 200 ms**.
- **Gateway**: 1 session per `client_id`, ≤ **25,000 frames/s/session**, up to **16 `client_id`s**, **72 h** replay window.
- **Settlement bank**: **50 req/s**, **2 in-flight/account**, **120 s** idempotency TTL, **1 live OAuth token**, maintenance up to **20 min**.
- **Payouts**: ~40 k/day normal; **1.5 M within 6 hours** at month-end.
- **SLOs**: zero loss of credited events, reader failover **< 30 s**, **0 double payments**.

---

## 1. Delivery Semantics, Hop by Hop

| Hop | Guarantee | Mechanism & exact ordering relative to effect |
|---|---|---|
| **Gateway → Reader** | **At-least-once** | Per-channel `Sequencer` drops `seq < expected` (regardless of `poss_dup`), requests go-back-N `RESEND` on `seq > expected`, retries lost resends (1.2 s), and probes idle channels with credit (3.5 s) for tail loss. On reconnect, `LOGON.resume` is read from **PostgreSQL `merchants.last_seq`** (the durable source of truth), never from Redis. |
| **Reader → Broker (Redpanda)** | **At-least-once, strictly ordered per channel** | Kafka producer configured with `enable.idempotence=true`, `acks=all` (prod: RF=3, `min.insync.replicas=2`), `retries=INT_MAX`, `key=merchant_id`. Every `DATA` frame is published with `epoch`, `seq`; `NOTICE`/`GAP_FILL` emit `SKIP(seq, end_seq)`. **Credit is replenished only inside the broker delivery-ack callback**, tying upstream credit directly to broker durability. |
| **Broker → Consumer** | **At-least-once** | Consumer disables auto-commit (`enable.auto.commit=false`), uses `cooperative-sticky` rebalance, polls batches up to 1,000 records, and calls synchronous `commit()` **only after** the PostgreSQL transaction commits. |
| **Consumer → PostgreSQL** | **Effectively-once** | Single `READ COMMITTED` transaction locks batch merchants `FOR UPDATE` in sorted `merchant_id` order, applies only `seq == last_seq + 1` (or `SKIP` covering `last_seq + 1`), treats `seq <= last_seq` as a no-op duplicate, and updates `merchants.last_seq` atomically with `auths`, `captures`, `balance_history`, and `payouts`. |
| **PostgreSQL → Payout Executor → Bank** | **Effectively-once** (residual window noted in §7) | `PAYOUT_REQUEST` creates the `payouts` row (the outbox) atomically with deducting `settled_minor`. Executor claims `status='pending'` with `FOR UPDATE SKIP LOCKED` + 25 s lease, **commits `phase='sending'`, `idem_key='{payout_id}:g{gen}'`, `last_sent_at=now()` BEFORE the HTTP POST**. Ambiguous outcomes (`502`, timeout, `409 request_in_progress`, or crash recovery with `phase='sending'`) enter `resolving` and query `GET ?reference=` after the uncertainty window before ever bumping `generation`. |

---

## 2. Fencing a Paused Leader (45 s `SIGSTOP`)

**Timeline:**
1. Leader `R1` holds Redis lock `bosp:leader` (TTL 5 s, renewed every 1.5 s) and gateway session **`epoch = 10`**.
2. `R1` is paused (`SIGSTOP` for 45 s) while holding received-but-unpublished frames `(M-1, seq=501..505)` in RAM and an open Kafka producer buffer.
3. At `t + 5 s`, Redis lock expires. Standby `R2` acquires `bosp:leader` via `SET NX PX 5000`.
4. `R2` queries PostgreSQL `merchants.last_seq` (say `M-1: 500`), logs on to the gateway, and receives **`epoch = 11`**. The gateway immediately sends `LOGOUT {"reason": "superseded"}` to `R1` and closes `R1`'s socket.
5. `R2` executes:
   ```sql
   UPDATE reader_fence SET epoch = 11, holder = 'R2', since = now()
   WHERE id = 1 AND epoch < 11 RETURNING epoch;
   ```
   Only after this commits does `R2` grant credit and publish `(M-1, seq=501..505, epoch=11)`.
6. At `t + 45 s`, `R1` receives `SIGCONT`.
   - **Check 1 (Leader watchdog):** `loop_gap = 45 s > 1.5 * hb_s` immediately aborts the session; `elector.is_valid()` is `false` (45 s > 4.4 s) so `R1` drops buffered frames without publishing.
   - **Check 2 (Redis CAS):** When `R1` attempts lock renew/release, the Lua script sees `GET bosp:leader == R2 ≠ R1` and returns `0` — `R1` cannot extend or delete `R2`'s lock.
   - **Check 3 (Gateway `LOGOUT superseded`):** `R1` reads `LOGOUT` / EOF and steps down.
   - **Check 4 (Consumer epoch filter):** If `R1` had already flushed `(M-1, seq=501, epoch=10)` into the producer socket before waking, any consumer that has seen `epoch=11` on that partition drops `epoch=10`.
   - **Check 5 (PostgreSQL `last_seq` guard — the ultimate fence):** Even if `(M-1, seq=501, epoch=10)` arrived *before* `epoch=11`, channel content is deterministic per `(merchant_id, seq)`. Whichever arrives first advances `last_seq = 501`; the duplicate is a no-op.

**Fencing token:** the gateway-issued strictly increasing `session_epoch`, recorded monotonically in `reader_fence` and checked by consumers on every message (plus `merchants.last_seq` in Postgres).

**Why a TTL lock alone is insufficient:** Redis locks are **advisory** — a GC/VM/SIGSTOP pause longer than TTL lets a second leader acquire while the first still believes it holds the lock; clock drift can expire leases early; and a Redis wipe erases the lock completely.

---

## 3. Backpressure & Memory Bounds

Scenario: **30,000 events/s** ingress, broker slows to **10,000 events/s** for **10 minutes (600 s)**.

- **Accumulated backlog:** `(30,000 − 10,000) × 600 s = 12,000,000 events`.
- **Byte size:** at ~400 B raw JSON (~150 B lz4-compressed), **4.8 GB uncompressed** (**~1.8 GB compressed**).
- **Where it lives:**
  1. **Gateway (primary buffer):** once credit stops flowing, the gateway pauses sending per channel (its 72 h replay log absorbs the excess: `30,000 × 600 × 400 B = 7.2 GB` peak — tiny vs 72 h capacity).
  2. **Reader RAM (strictly bounded):** `CreditManager` caps `broker_in_flight` per channel at `window = 1,000` frames and `librdkafka` caps `queue.buffering.max.messages = 200,000` / `256 MB` (`queue.buffering.max.kbytes = 262,144`). Total reader heap stays **< 384 MB**.
  3. **Broker disk (if Postgres slows instead of broker):** Redpanda holds 72 h retention on NVMe (at 4 k/s steady: `4,000 × 86,400 × 3 × 150 B ≈ 155 GB` compressed).
  4. **Consumer RAM (strictly bounded):** `consume(num_messages=1000)` + 1 batch in flight ≈ **< 5 MB** working set per consumer.
- **How credit participates:** Credit is granted only on broker delivery acks (so a stalled broker immediately freezes credit replenishment), AND normal credit refills pause whenever `acked_seq − db_applied_seq > 6,000` per channel (so a stalled Postgres pushes backpressure cleanly to the gateway). Channels with a pending `RESEND` keep a minimum floor of `64` credit so gap recovery never starves.

---

## 4. Partitioning, Zipf Skew & Multi-Session Scaling

- **Key:** `merchant_id` (required for strict per-merchant ordering).
- **Partition count:** **512 partitions** (production; 32 locally).
  - With 60,000 merchants, ~117 merchants share each partition on average.
  - 512 partitions allow scaling consumers up to 512 processes while keeping metadata overhead and rebalance time small (< 3 s with `cooperative-sticky`).
- **Hot-merchant ceiling:** Top 1% = 600 merchants carry ~40% of 30 k/s = 12 k/s (~20/s average for top 1%, but the #1 Zipf merchant at exponent `s=0.9` over 60 k carries `1 / H_60000 ≈ 0.8–1.2%` of total ≈ **250–360 events/s**). One PostgreSQL batched consumer applies ~**2,000–4,000 events/s/partition**, so even a single #1 merchant fits easily on one partition/worker (~10% of worker capacity).
  - **If a single merchant ever exceeds one partition/worker:** (1) isolate it onto dedicated partitions via a custom partitioner (preventing noisy-neighbor stalls for the other 116 merchants on that hash bucket), (2) increase batch size + pipeline `UNNEST` writes, (3) split read-side `balance_history` inserts asynchronously to a second consumer or Timescale/OLAP sink while keeping running-balance + `last_seq` updates synchronous.
- **Scaling past 25,000 frames/s (up to 16 `client_id`s):**
  - Peak 30 k/s exceeds one 25 k/s session, so run **4 active `client_id`s** (`bo-ledger-0..3`, 7.5 k/s steady-peak each, room to burst to 100 k/s total; N+1 spare standby reader).
  - Maintain a Postgres table `channel_leases(channel_range_id PK, client_id, epoch, holder, lease_until)` assigning deterministic hash buckets of merchants (e.g., 64 shards across 4 sessions). Each session subscribes strictly to its assigned channels on `LOGON`.
  - On session failure, a coordinator (or standby electing via the shard lease) claims the shard, obtains a higher `session_epoch` from the gateway, updates `channel_leases` with `WHERE epoch < :new`, and resumes from `merchants.last_seq`. Two sessions never own the same channel concurrently; consumers fence on `(channel, epoch)`.

---

## 5. PostgreSQL at 3 Billion Rows (7-Year Retention)

```
merchants(merchant_id PK, ...)                     -- 60,000 rows (~12 MB) — HOT-updated
auths(event_id PK, merchant_id, amount, open)      -- prune closed auths > 90 d (~40 M hot rows)
captures(event_id PK, merchant_id, amount, refd)   -- partition by month (or archive > 24 m)
balance_history(merchant_id, seq, event_time,      -- ~3 B rows: RANGE-partitioned by month
                settled_minor, held_minor, reserve_minor)
  -- 84 monthly partitions (~36 M rows/partition, ~3.2 GB heap + ~2.4 GB index per month)
```

- **Exact `as_of` index in < 200 ms at 3 B rows:**
  - Covering index per monthly partition: `(merchant_id, event_time DESC, seq DESC) INCLUDE (settled_minor, held_minor, reserve_minor)`.
  - Each partition is ~36 M rows → B-tree depth is **4**. Starting from the partition containing `as_of`, an index-only scan (`LIMIT 1`) returns in **< 1 ms** (warm cache) or **~15–40 ms** (cold NVMe). If no row exists in that month (quiet merchant), a tiny `merchant_monthly_summary(merchant_id, month, closing_settled, closing_held, closing_reserve)` table answers the previous month's closing balance in **1 PK lookup (< 2 ms)** without scanning empty partitions!
  - **Write cost:** 1 extra B-tree index insertion per state-changing event (~1.5× index write amplification). Mitigated by writing only when `(settled, held, reserve)` actually changes (skipping `NOTICE`/`GAP_FILL`/rejections/ignored events).
- **Update-heavy rows & bloat:**
  - `merchants` (60 k rows) uses `fillfactor = 80` and aggressive autovacuum (`scale_factor = 0.05`, `naptime = 15s`). Because **no secondary indexes exist on `settled_minor`, `held_minor`, `fees_minor`, or `last_seq`**, updates are eligible for **HOT (Heap-Only Tuple)** updates — zero index writes and minimal bloat!
  - **Platform fees:** stored per merchant (`merchants.fees_minor`) rather than a global `platform_fees` row, completely eliminating cross-merchant write contention at 30 k/s. `/v1/platform/balances` sums 60 k rows (in RAM, ~8 ms) or reads a 5 s cached materialized view.
- **WAL volume per day:**
  - Per event: ~100 B `balance_history` tuple + ~120 B index update + ~150 B `merchants` HOT update (batched: ~1× per merchant per batch) + ~80 B `auths`/`captures` ≈ **~350–450 B WAL/event** (with `wal_compression=on`, ~220 B compressed).
  - At the **450 M/month baseline** (~15 M/day): ≈ **3.3 GB/day** compressed (~6 GB uncompressed).
  - Provisioned for sustained **4,000 events/s** (345 M/day): ≈ **75 GB/day** compressed (~140 GB uncompressed). At **30,000 events/s** peak hour: **~24 GB/hour** compressed.
- **`synchronous_commit` & `fsync`:**
  - Both **`on`** in production. For a money-moving ledger, losing acknowledged commits on power failure violates the zero-loss SLO. Batching 1,000 events per transaction amortizes the fsync cost (~0.5–2 ms) across 1,000 events → **< 2 µs/event**. Use **synchronous replication** to 1 standby in a second AZ (`synchronous_commit = remote_apply` or `on` depending on RPO=0 budget).
- **Connection pooling:**
  - **PgBouncer in transaction pooling mode** (e.g., 500 client conns → 60 server conns) for stateless API reads and payout executors; direct/session pool for migrations.
  - **Forbidden under transaction pooling:** session-level `pg_advisory_lock` (use `pg_advisory_xact_lock` or row leases instead), session `SET` statements (use `SET LOCAL` inside txns), `LISTEN/NOTIFY`, temp tables, and server-side named prepared statements (unless PgBouncer ≥ 1.21 protocol-level prepared statement tracking is enabled).

---

## 6. Isolation Levels & Concrete `READ COMMITTED` Anomaly

| Transaction | Isolation | Why |
|---|---|---|
| Ledger consumer `apply_batch` | `READ COMMITTED` + **`SELECT ... FOR UPDATE` (sorted)** | Single-row serialization per merchant via row lock; avoids unnecessary `SERIALIZATION FAILURE` retries at high throughput while guaranteeing linearizable per-merchant ordering. |
| Payout executor `claim_batch` | `READ COMMITTED` + **`FOR UPDATE SKIP LOCKED`** | Non-blocking parallel claiming across replicas with zero double-claims. |
| Payout write-ahead / terminal updates | `READ COMMITTED` + **`WHERE lease_owner = %s AND lease_until > now()`** | Compare-and-swap on lease owner prevents stale executor overwrites. |
| Read API `balance` / `as_of` / `platform` | `READ COMMITTED` | Single-statement snapshot reads; immutable `balance_history` rows never mutate. |

**Concrete anomaly if `SELECT ... FOR UPDATE` were removed from `apply_batch`:**
Suppose two workers simultaneously process `(M-1, seq=10, PAYOUT_REQUEST $800)` and `(M-1, seq=10, PAYOUT_REQUEST $800)` (a redelivery race after a stale epoch) when `settled=1000, last_seq=9`.

| Step | Worker A (`READ COMMITTED`, no `FOR UPDATE`) | Worker B (`READ COMMITTED`, no `FOR UPDATE`) |
|---|---|---|
| 1 | `SELECT settled=1000, last_seq=9 FROM merchants` | |
| 2 | | `SELECT settled=1000, last_seq=9 FROM merchants` |
| 3 | Sees `seq=10 == 9+1`, `1000 >= 800`: computes `settled=200, last_seq=10` | |
| 4 | `INSERT INTO payouts ('M-1:10', 'pending')` | |
| 5 | `UPDATE merchants SET settled=200, last_seq=10; COMMIT` | |
| 6 | | Sees stale `last_seq=9` from step 2; computes `settled=200, last_seq=10` (or with two different events `seq=10` and `seq=11` — lost update: **overwrites `settled` ignoring Worker A's deduction!**) |

With `FOR UPDATE`, Worker B blocks at step 2 until Worker A commits step 5, then sees the **updated** `settled=200, last_seq=10` and cleanly skips the duplicate (or applies `seq=11` on top of `200`).

---

## 7. Payout Maths & Ambiguity State Machine

### Month-end math (1.5 M payouts in 6 h vs 50 req/s, 2 in-flight/account)
- **Arrival rate:** `1,500,000 / (6 × 3,600 s) = 69.4 payouts/s`.
- **Bank capacity:** `50 req/s` → deficit of **19.4 payouts/s**.
- **Peak backlog (end of hour 6):** `(69.4 − 50) × 21,600 s` = **420,000 payouts** queued.
- **Total drain time:** `1,500,000 / 50 = 30,000 s` = **8.33 hours** (2.33 h tail past the 6 h window). Including ~3% pre-commit failures/retries + 2% hangs + a 20 min maintenance window (+20 min), realistic wall-clock drain is **~9.0–9.3 hours**.
- **Who waits longest:** With `2 in-flight/account` and ~0.9 s avg bank latency, **one account is capped at `2 / 0.9 ≈ 2.2 payouts/s`**. If a hot Zipf merchant submits 10,000 payouts at month-end, it alone takes `~75 min` even with the whole bank idle — and under FIFO queueing it starves or gets starved depending on arrival order. Fix in production: **deficit round-robin (DRR) per account** + priority lane for small merchants so one hot merchant never monopolizes queue position.

### Ambiguity protocol state machine

```mermaid
stateDiagram-v2
    [*] --> queued : PAYOUT_REQUEST accepted (tx outbox)
    queued --> sending : lease acquired + write-ahead (idem_key=id:gN, last_sent_at=now)
    sending --> paid : 201 / 200 Idempotent-Replayed
    sending --> failed : 422 account_closed (never retry)
    sending --> queued : 401 (refresh token) / 409 too_many_inflight / 429 / 503 pre-commit
    sending --> resolving : 502 / timeout / transport error / 409 request_in_progress / lease expired
    resolving --> paid : GET ?reference= returns >=1 row (CRITICAL alert if >1)
    resolving --> resolving : 503 maintenance / 429 / 0 rows & elapsed < 18s
    resolving --> queued : 0 rows & elapsed >= 18s -> generation++, new idem_key
    paid --> [*]
    failed --> [*]
```

### Where a double payment can *still* occur & how we detect it
1. **Stall > uncertainty window inside the bank/network:** A client writes the HTTP POST at `t=0`, the bank receives and pauses for **> 18 s before committing** (exceeding `min_absent_age_s`), our resolver searches at `t=18 s`, sees `0` rows, bumps `generation`, and sends `g2` — then the stalled `g1` finally commits!
   - **Mitigation:** set `min_absent_age_s` strictly above the bank's hard server-side request timeout + search lag + clock skew, and prefer reusing `g1` while `now - key_first_sent_at < idempotency_ttl - margin`.
2. **Detection:** Every `GET ?reference=` checks `len(rows) > 1` → increments `payouts_double_payment_detected_total` and logs `CRITICAL DOUBLE_PAYMENT_DETECTED`, paging on-call immediately. Nightly bank settlement-file reconciliation cross-checks every `reference` for duplicate debits.

---

## 8. Failure Modes

| Failure | What happens | Self-heals? | Pages a human? |
|---|---|---|---|
| **Redis lost / flushed** | Leader lock, OAuth token, rate limiter, and account semaphores vanish. Correctness is unaffected (resume & fence are in Postgres; payouts are claimed from Postgres). Brief ~5 s blip while a reader re-acquires and token refreshes (bank's own limits protect us). | **Yes** | Warning only if Redis stays down > 2 min |
| **PostgreSQL failover to async replica** | Committed txns within replication lag (`RPO > 0`) may be lost: both `merchants.last_seq` and `payouts` could rewind! **Detection:** gateway `last_seq` > DB `last_seq` (safe — reader simply replays lost ledger events from the 72 h gateway replay buffer!), AND compare bank settlement statement / `GET ?reference=` for any `PAYOUT_REQUEST` re-applied after failover **before** calling POST (so a paid payout lost in async failover is **not** paid twice!). | Ledger: **Yes** (replays from gateway). Payouts: **Manual reconciliation gate** on failover before resuming executors. | **Yes (SEV-1)** on any async failover |
| **Broker partition-leader loss** | Redpanda Raft elects a new leader in ~1–3 s. Producer (`acks=all, retries=INT_MAX`) retries transparently; consumers pause briefly on affected partition then continue. Zero loss / duplicates. | **Yes** | Alert if leader election > 30 s or under-replicated partitions persist |
| **Checkpoint older than 72 h replay window** | Gateway can no longer replay from `resume`. Reader fails `LOGON` / detects missing seqs. Must **halt** channel (never skip silently!) and trigger acquirer batch-snapshot backfill + ledger rebuild/reconciliation. | **No** | **Yes (SEV-1)** |
| **Poison event** | Schema-invalid or crashing event causes consumer rollback loop on its partition. Unknown event *types* are safely ignored (`last_seq` advances); truly malformed payloads are routed to a per-channel halt/DLQ alert after N retries rather than skipping money-moving seqs silently. | Unknown type: **Yes**. Corrupt payload: **No**. | **Yes** |

---

## 9. Three Tradeoffs Made

1. **Redpanda over Apache Kafka (KRaft):** Faster startup (~4 s vs ~30 s), single binary, lower RAM on Docker Desktop, identical wire protocol and semantics (`enable.idempotence`, `acks=all`, `cooperative-sticky`). *Tradeoff:* slightly smaller ecosystem tooling than vanilla Kafka. *With more time:* benchmark Kafka KRaft vs Redpanda at 30 k/s with RF=3 + TLS.
2. **Synchronous `balance_history` writes per state-changing event:** Keeps `as_of` trivial, exact, and sub-50 ms p99 without replaying an event log, at the cost of extra heap + index write amplification (~1.5×). *With more time:* add monthly partitioning + `merchant_monthly_summary` snapshots and offload historical partitions to cold storage (Parquet/S3) with transparent query routing.
3. **Conservative `resolving` path (search after 4.5 s, wait 18 s before `generation++`):** Prioritizes **zero double payments** over tail latency on ambiguous payouts (a hung payout takes ~5–18 s to resolve instead of retrying in 1 s). *With more time:* add **same-key idempotent retry** when `now - key_first_sent_at < idempotency_ttl - 15s` to resolve `502`s faster while keeping search-before-bump strictly for expired keys.
