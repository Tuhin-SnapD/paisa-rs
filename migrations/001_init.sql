-- Paisa-rs PostgreSQL Schema (Migration 001)
-- Enforces double-entry immutability, durable idempotency, and auditability.

CREATE TABLE IF NOT EXISTS accounts (
    id UUID PRIMARY KEY,
    code VARCHAR(32) NOT NULL,
    name TEXT NOT NULL,
    account_type VARCHAR(16) NOT NULL CHECK (account_type IN ('Asset', 'Liability', 'Equity', 'Revenue', 'Expense')),
    parent_id UUID REFERENCES accounts(id),
    currency CHAR(3) NOT NULL CHECK (currency IN ('USD', 'EUR', 'GBP', 'INR')),
    non_negative BOOLEAN NOT NULL DEFAULT FALSE,
    created_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS payment_events (
    event_id UUID PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    source_system VARCHAR(64) NOT NULL,
    payment_ref VARCHAR(128) NOT NULL,
    merchant_id VARCHAR(128) NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency CHAR(3) NOT NULL,
    status VARCHAR(32) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    event_timestamp BIGINT NOT NULL,
    received_timestamp BIGINT NOT NULL,
    schema_version INTEGER NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_payment_events_ref ON payment_events(payment_ref);
CREATE INDEX IF NOT EXISTS idx_payment_events_ts ON payment_events(event_timestamp);

CREATE TABLE IF NOT EXISTS journals (
    id UUID PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    event_id UUID REFERENCES payment_events(event_id),
    description TEXT NOT NULL,
    reversal_of UUID REFERENCES journals(id),
    created_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_entries (
    id BIGSERIAL PRIMARY KEY,
    journal_id UUID NOT NULL REFERENCES journals(id),
    account_id UUID NOT NULL REFERENCES accounts(id),
    side VARCHAR(6) NOT NULL CHECK (side IN ('Debit', 'Credit')),
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency CHAR(3) NOT NULL,
    memo TEXT
);

CREATE INDEX IF NOT EXISTS idx_journal_entries_account ON journal_entries(account_id);
CREATE INDEX IF NOT EXISTS idx_journal_entries_journal ON journal_entries(journal_id);

-- Prevent updates or deletes on posted journals and journal entries
CREATE OR REPLACE FUNCTION reject_ledger_mutation() RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'Paisa-rs ledger entries are immutable; post a compensating reversal instead';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_journals_immutable ON journals;
CREATE TRIGGER trg_journals_immutable
    BEFORE UPDATE OR DELETE ON journals
    FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_journal_entries_immutable ON journal_entries;
CREATE TRIGGER trg_journal_entries_immutable
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope VARCHAR(64) NOT NULL,
    idempotency_key TEXT NOT NULL,
    event_id UUID NOT NULL,
    journal_id UUID NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (scope, idempotency_key)
);

CREATE TABLE IF NOT EXISTS duplicate_audit_log (
    id BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    original_event_id UUID NOT NULL,
    duplicate_event_id UUID NOT NULL,
    detected_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS dead_letter_events (
    id BIGSERIAL PRIMARY KEY,
    line_number INTEGER NOT NULL,
    raw_payload TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS transactional_outbox (
    id UUID PRIMARY KEY,
    topic VARCHAR(128) NOT NULL,
    partition_key VARCHAR(128) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(16) NOT NULL CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    created_at BIGINT NOT NULL,
    published_at BIGINT
);

CREATE TABLE IF NOT EXISTS bank_statement_lines (
    id UUID PRIMARY KEY,
    source VARCHAR(64) NOT NULL,
    statement_ref VARCHAR(128) NOT NULL UNIQUE,
    payment_ref VARCHAR(128) NOT NULL,
    amount_minor BIGINT NOT NULL,
    fee_minor BIGINT NOT NULL DEFAULT 0,
    currency CHAR(3) NOT NULL,
    value_date BIGINT NOT NULL,
    booking_timestamp BIGINT NOT NULL,
    description TEXT NOT NULL,
    batch_id VARCHAR(128)
);

CREATE TABLE IF NOT EXISTS reconciliation_runs (
    id UUID PRIMARY KEY,
    rule_version VARCHAR(32) NOT NULL,
    created_at BIGINT NOT NULL,
    summary JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS reconciliation_exceptions (
    id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES reconciliation_runs(id),
    category VARCHAR(64) NOT NULL,
    payment_ref VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL CHECK (status IN ('OPEN', 'RESOLVED', 'IGNORED')),
    resolution_note TEXT,
    resolved_by VARCHAR(128),
    resolved_at BIGINT,
    evidence JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS replay_runs (
    id UUID PRIMARY KEY,
    source_label TEXT NOT NULL,
    original_hash CHAR(64) NOT NULL,
    replayed_hash CHAR(64) NOT NULL,
    deterministic BOOLEAN NOT NULL,
    created_at BIGINT NOT NULL,
    report JSONB NOT NULL
);
