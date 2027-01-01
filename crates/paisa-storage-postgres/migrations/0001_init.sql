-- Paisa-rs: durable storage for the ledger, its idempotency guard and its transactional outbox.
-- Money is always integer minor units. Nothing here stores floats.

CREATE TABLE IF NOT EXISTS accounts (
    id            uuid PRIMARY KEY,
    code          text        NOT NULL,
    name          text        NOT NULL,
    account_type  text        NOT NULL,
    parent_id     uuid        REFERENCES accounts (id),
    currency      text        NOT NULL,
    non_negative  boolean     NOT NULL,
    created_at    bigint      NOT NULL,
    doc           jsonb       NOT NULL,
    UNIQUE (code, currency)
);

CREATE TABLE IF NOT EXISTS payment_events (
    seq            bigserial   PRIMARY KEY,
    event_id       uuid        NOT NULL UNIQUE,
    payment_ref    text        NOT NULL,
    event_type     text        NOT NULL,
    amount_minor   bigint      NOT NULL,
    currency       text        NOT NULL,
    occurred_at    bigint      NOT NULL,
    inserted_at    bigint      NOT NULL,
    doc            jsonb       NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_transactions (
    id               uuid PRIMARY KEY,
    idempotency_key  text        NOT NULL UNIQUE,
    event_id         uuid        REFERENCES payment_events (event_id),
    created_at       bigint      NOT NULL,
    doc              jsonb       NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_entries (
    journal_id    uuid    NOT NULL REFERENCES journal_transactions (id) ON DELETE CASCADE,
    seq           integer NOT NULL,
    account_id    uuid    NOT NULL REFERENCES accounts (id),
    side          text    NOT NULL CHECK (side IN ('debit', 'credit')),
    amount_minor  bigint  NOT NULL CHECK (amount_minor >= 0),
    currency      text    NOT NULL,
    PRIMARY KEY (journal_id, seq)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope       text   NOT NULL,
    key         text   NOT NULL,
    event_id    uuid   NOT NULL,
    journal_id  uuid   NOT NULL,
    created_at  bigint NOT NULL,
    PRIMARY KEY (scope, key)
);

CREATE TABLE IF NOT EXISTS duplicate_logs (
    id                  uuid PRIMARY KEY,
    scope               text   NOT NULL,
    key                 text   NOT NULL,
    original_event_id   uuid   NOT NULL,
    duplicate_event_id  uuid   NOT NULL,
    detected_at         bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
    id             uuid PRIMARY KEY,
    topic          text   NOT NULL,
    partition_key  text   NOT NULL,
    payload        jsonb  NOT NULL,
    status         text   NOT NULL CHECK (status IN ('pending', 'published')),
    created_at     bigint NOT NULL,
    published_at   bigint
);

CREATE INDEX IF NOT EXISTS journal_entries_account_idx ON journal_entries (account_id);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox (status, created_at);
