# AI Usage Log (`AI-USAGE.md`)

This project was designed, implemented, and verified with AI assistance (**Antigravity** — planning and execution models). All architectural decisions, delivery semantics, fencing invariants, and incident root causes were reviewed and verified directly against the running harness, PostgreSQL 16, Redis 7, and Redpanda.

## Tools Used & Purpose

| Tool | What it was used for |
|---|---|
| Antigravity | Reading the brief/harness/incumbent code, drafting the implementation plan and Docker Desktop setup, scaffolding services, writing unit/integration/reproducer tests, drafting `REVIEW.md` and `DESIGN.md`, and running Docker verification. |
| Docker Desktop + Compose v5 (arm64) | Running the full pipeline (`gateway`, `bank`, `postgres`, `redis`, `redpanda`, `reader`×2, `consumer`×4, `payouts`×2, `api`, `tests`, `verify`). |
| `pytest`, `ruff` | Unit/integration/reproducer test execution and lint verification. |

## Three Concrete Places Where Initial AI Code / Assumptions Were Wrong & How They Were Caught

1. **`PayoutExecutor.__init__` silently overrode explicit `first_search_delay_s` in tests.**
   - *What happened:* The initial constructor wrote `self.first_search_delay_s = max(first_search_delay_s, search_lag_s + 1.5)`. When unit/integration tests (`test_executor_vs_bank.py` and `test_r1_double_payment_idem_key.py`) passed `first_search_delay_s=0.0, search_lag_s=0.0` for fast feedback, the executor silently forced a `1.5 s` wait before searching, leaving the payout stuck in `pending` when the test asserted `paid`.
   - *How it was caught & fixed:* Both `test_executor_vs_bank.py` and `test_r1` failed immediately inside Docker pytest. Changed the constructor to take `first_search_delay_s: float | None = None`, applying the safe `max(DEFAULT_FIRST_SEARCH_DELAY_S, search_lag_s + 1.5)` default only when callers omit an override.

2. **`docker compose --profile test run` without `--no-deps` recreated live `postgres` and `redis` mid-run.**
   - *What happened:* The initial `Makefile` and test invocation ran `docker compose --profile test run --rm tests` without `--no-deps`. Because `tests` declared `depends_on: [postgres, redis]`, running tests while the pipeline was live triggered Compose to recreate both `postgres` and `redis`, interrupting the active `reader` and `api` connections.
   - *How it was caught & fixed:* Observed `AdminShutdown: terminating connection due to administrator command` in `api` and `payouts` logs during the first smoke run (which incidentally proved the pipeline self-healed and still passed `verify.py check`!). Updated `Makefile` and `scripts/e2e.sh` to pass `--no-deps` for one-shot `verify` and `tests` invocations.

3. **Consumer lag reporting treated `OFFSET_INVALID (-1001)` as offset `0` and `PARTITION_LAG.remove()` lacked a `KeyError` guard.**
   - *What happened:* Right after a `cooperative-sticky` rebalance in `services/consumer/main.py`, `consumer.position(assigned_partitions)` returns `-1001` (`OFFSET_INVALID`) before the first fetch. Coercing that via `max(0, tp.offset)` reported a phantom lag of `3000` on partition `9` in `/v1/ops/status`. Separately, calling `PARTITION_LAG.remove(str(p.partition))` in `on_revoke` without guarding `KeyError` would crash if a partition was revoked before its first lag sample.
   - *How it was caught & fixed:* Spotted the phantom `3000` entry on `/v1/ops/status` after `verify.py` passed, and caught the unguarded `remove()` during code review. Updated `consumer/main.py` to skip `tp.offset < 0` and suppress `KeyError` on `PARTITION_LAG.remove()`.

*(Bonus catch during test execution: `test_split_at_every_byte_boundary` in `test_framing.py` asserted `dec.buffered_bytes > 0` after feeding `raw[:4]`, forgetting that `FrameDecoder` consumes the complete 4-byte length header into `self._expected_len` as soon as byte 4 arrives.)*
