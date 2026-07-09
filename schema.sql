-- schema.sql — Postgres is the SOURCE OF TRUTH for transactions and their flags.
-- Applied at app startup (CREATE ... IF NOT EXISTS is idempotent, so re-running on
-- every boot is safe). A production system would use versioned migrations
-- (Alembic); for a demo, idempotent DDL on boot is the simplest thing that works.

CREATE TABLE IF NOT EXISTS transactions (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    -- Client-generated idempotency key (a UUID). The UNIQUE constraint is the
    -- mechanism that makes retries safe: a duplicate is rejected by the DATABASE,
    -- not by racy application logic. This is what protects against double-counting
    -- when a client times out and retries a request that actually succeeded.
    idempotency_key   TEXT NOT NULL UNIQUE,

    -- Business identifiers / payload.
    txn_id            TEXT NOT NULL,
    user_id           TEXT NOT NULL,
    -- Money stored as NUMERIC so the DB is the precision authority (no float drift).
    -- The API model uses float in transit because
    -- amounts are only ever used as ML/rule FEATURES, never for ledger arithmetic.
    amount            NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    currency          TEXT NOT NULL,
    merchant          TEXT NOT NULL,
    merchant_category TEXT NOT NULL,
    lat               DOUBLE PRECISION NOT NULL,
    lon               DOUBLE PRECISION NOT NULL,

    -- event_ts = when the txn happened (client clock); received_at = when WE got it.
    -- Keeping both lets us reason about clock skew and ingestion lag separately.
    event_ts          TIMESTAMPTZ NOT NULL,
    received_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Scoring results. NULL until the worker scores the transaction and fills them in.
    score             INTEGER,
    flagged           BOOLEAN,
    rules_fired       JSONB,
    ml_score          DOUBLE PRECISION,
    scored_at         TIMESTAMPTZ,

    -- Async LLM explanation, filled by the explainer worker AFTER flagging.
    -- NULL = no explanation yet / unavailable -> the dashboard falls back to the
    -- structured rules_fired breakdown. The explanation is an enhancement, never the
    -- record of WHY (that's rules_fired).
    explanation       TEXT,
    explained_at      TIMESTAMPTZ
);

-- Idempotent migration: add these columns to a table that already existed before they
-- were introduced (CREATE TABLE IF NOT EXISTS above won't alter an existing table).
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS explanation  TEXT;
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS explained_at TIMESTAMPTZ;

-- Composite index on (user_id, event_ts).
-- This exists specifically to make the NAIVE Postgres feature path (the A/B
-- benchmark) as fast as Postgres can reasonably make it: "count this user's txns in
-- the last 10 minutes" and "average their recent amount" become index range scans
-- instead of full-table scans. We index it so the Redis-vs-Postgres comparison is
-- HONEST — we're not handicapping Postgres to make Redis look good.
CREATE INDEX IF NOT EXISTS idx_txn_user_time ON transactions (user_id, event_ts DESC);
