-- Blue Ocean Settlement Stream schema (PostgreSQL 16)
-- All monetary values are integer minor units (BIGINT).

CREATE TABLE IF NOT EXISTS schema_migrations (
    version     text PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);

-- Per-merchant running state + sequence guard + per-merchant accumulated platform fees.
-- Keeping fees_minor per merchant avoids a single global hot row on platform_fees.
CREATE TABLE IF NOT EXISTS merchants (
    merchant_id    text PRIMARY KEY,
    currency       text NOT NULL DEFAULT '',
    reserve_minor  bigint NOT NULL DEFAULT 0,
    bank_account   text NOT NULL DEFAULT '',
    settled_minor  bigint NOT NULL DEFAULT 0,
    held_minor     bigint NOT NULL DEFAULT 0,
    fees_minor     bigint NOT NULL DEFAULT 0,
    last_seq       bigint NOT NULL DEFAULT 0,
    updated_at     timestamptz NOT NULL DEFAULT now()
) WITH (fillfactor = 80);

CREATE TABLE IF NOT EXISTS auths (
    event_id      text PRIMARY KEY,
    merchant_id   text NOT NULL,
    amount_minor  bigint NOT NULL,
    open          boolean NOT NULL DEFAULT true
) WITH (fillfactor = 85);

CREATE TABLE IF NOT EXISTS captures (
    event_id        text PRIMARY KEY,
    merchant_id     text NOT NULL,
    amount_minor    bigint NOT NULL,
    refunded_minor  bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 85);

-- Immutable balance snapshots for exact O(log n) point-in-time (?as_of=) queries.
CREATE TABLE IF NOT EXISTS balance_history (
    merchant_id    text NOT NULL,
    seq            bigint NOT NULL,
    event_time     timestamptz NOT NULL,
    settled_minor  bigint NOT NULL,
    held_minor     bigint NOT NULL,
    reserve_minor  bigint NOT NULL,
    PRIMARY KEY (merchant_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_balance_history_as_of
    ON balance_history (merchant_id, event_time DESC, seq DESC)
    INCLUDE (settled_minor, held_minor, reserve_minor);

-- Serves as both the payouts state table and the transactional outbox.
-- account and currency are snapshotted at the sequence position of PAYOUT_REQUEST.
CREATE TABLE IF NOT EXISTS payouts (
    payout_id          text PRIMARY KEY,
    merchant_id        text NOT NULL,
    account            text NOT NULL,
    currency           text NOT NULL,
    amount_minor       bigint NOT NULL,
    status             text NOT NULL CHECK (status IN ('pending', 'paid', 'failed', 'rejected')),
    phase              text NOT NULL CHECK (phase IN ('queued', 'sending', 'unknown', 'resolving', 'done')),
    generation         int NOT NULL DEFAULT 1,
    idem_key           text,
    key_first_sent_at  timestamptz,
    last_sent_at       timestamptz,
    attempts           int NOT NULL DEFAULT 0,
    bank_payout_id     text,
    reason             text,
    next_attempt_at    timestamptz NOT NULL DEFAULT now(),
    lease_owner        text,
    lease_until        timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_payouts_pending_claim
    ON payouts (next_attempt_at, payout_id)
    WHERE status = 'pending';

-- Append-only audit trail of bank calls and outcomes.
CREATE TABLE IF NOT EXISTS payout_attempts (
    id           bigserial PRIMARY KEY,
    payout_id    text NOT NULL,
    generation   int NOT NULL,
    idem_key     text NOT NULL,
    sent_at      timestamptz NOT NULL DEFAULT now(),
    http_status  int,
    error        text,
    outcome      text NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_payout_attempts_payout
    ON payout_attempts (payout_id, id DESC);

-- Monotonic session fencing token issued by the gateway (session_epoch).
CREATE TABLE IF NOT EXISTS reader_fence (
    id      int PRIMARY KEY CHECK (id = 1),
    epoch   bigint NOT NULL DEFAULT 0,
    holder  text NOT NULL DEFAULT '',
    since   timestamptz NOT NULL DEFAULT now()
);

INSERT INTO reader_fence (id, epoch, holder)
VALUES (1, 0, '')
ON CONFLICT (id) DO NOTHING;
