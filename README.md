# Paisa-rs

[![CI](https://github.com/Tuhin-SnapD/paisa-rs/actions/workflows/central-ci.yml/badge.svg)](https://github.com/Tuhin-SnapD/paisa-rs/actions/workflows/central-ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2021%20edition-orange.svg)](Cargo.toml)
[![Status](https://img.shields.io/badge/status-phases%201--10%20built%2C%20Postgres%20%2B%20Kafka%20%2B%20gRPC%20%2B%20OTel-orange.svg)](#what-works-today)

**A double-entry ledger and three-way reconciliation engine in Rust: ingest payment events, post balanced journals, match gateway transactions against bank settlements, and replay the whole history to prove it is deterministic.**

Core guarantee: every accepted financial event is traceable, every posted journal is balanced, every duplicate is handled safely, and every financial state is reproducible from the same event sequence.

> **Status: phases 1-10 are built and tested.** The ledger, ingestion parsers, three-way reconciliation, deterministic replay, REST API, CLI and dashboard work against an in-process repository seeded from fixtures. On top of that, PostgreSQL persistence runs against a real server, the transactional outbox delivers to a real Kafka broker, a Tonic gRPC server serves the `PaisaEngine` contract from `proto/paisa.proto`, and service spans export over OTLP to a real collector. Each of those is covered by a test that starts the real service, not a mock.
>
> **Not built:** authentication, tenant isolation, rate limiting (phase 11), Kafka consumer groups with offset commits tied to ledger transactions, OTLP metric export, and the chaos/scale suites (phase 12). The README says so wherever it applies rather than implying the whole stack is production ready.

## Quickstart

Requires a Rust toolchain (stable). No database, no Docker, no API keys.

```bash
git clone https://github.com/Tuhin-SnapD/paisa-rs.git
cd paisa-rs
cargo build --workspace
cargo test --workspace
```

Generate a synthetic day of payments and bank settlements, then reconcile it:

```bash
cargo run -p paisa-cli -- generate-fixtures --out-dir ./fixtures --count 100
cargo run -p paisa-cli -- reconcile --events ./fixtures/day-01.jsonl --statements ./fixtures/bank-day-01.csv
```

Prove the ledger is deterministic: replay the same events into a shadow ledger and compare SHA-256 state hashes.

```bash
cargo run -p paisa-cli -- replay --date 2026-12-05 --source ./fixtures/day-01.jsonl --verify-determinism
```

Run the REST API with a seeded demo dataset, then the dashboard:

```bash
cargo run -p paisa-cli -- serve --host 127.0.0.1 --port 8080 --seed 120
# http://127.0.0.1:8080/v1/health, /v1/overview, /v1/openapi.json
cd dashboard && pnpm install && pnpm run dev    # http://127.0.0.1:5173
```

## The short version

**Problem.** A payment ledger has to answer two questions with evidence, not assertion: is every journal balanced, and do the gateway, the bank and the ledger agree about the same money? In most systems that proof is a spreadsheet someone rebuilds by hand every month.

**Number.** One command reconciles the bundled day: **100 gateway events, 99 bank lines and 100 journals** into **80 matched** and **21 classified exceptions** (5 amount mismatches, 4 duplicate settlements, 6 missing in bank, 1 missing in gateway, 5 partial settlements). Replaying the same events rebuilds **100 journals across 24 accounts** and returns an **identical SHA-256 state hash** (`1f10e445…`) in **20 ms**. Reproduce:

```bash
cargo run -p paisa-cli -- reconcile --events ./fixtures/day-01.jsonl --statements ./fixtures/bank-day-01.csv
cargo run -p paisa-cli -- replay --date 2026-12-05 --source ./fixtures/day-01.jsonl --verify-determinism
```

**For.** Backend and payments engineers who want the reconciliation rules, the invariants and the replay check readable in one workspace instead of hidden in a vendor's black box.

**Demo.** `cargo run -p paisa-cli -- serve --seed 120` serves the REST API with a seeded day at `http://127.0.0.1:8080/v1/overview`, and `cd dashboard && pnpm run dev` opens the operations dashboard against it.

### Instead of

| Instead of | Use it when | This is for |
|---|---|---|
| An existing ledger platform (Blnk, Formance and similar) | You want a running ledger service and its ecosystem today | Reading and changing the reconciliation algorithm itself, in Rust, with the fixtures that prove it |
| A spreadsheet reconciliation | There is one provider, one bank account and a human who checks it | A repeatable run with typed exception categories, confidence scores and a deterministic replay |
| Accounting tools (Beancount, ledger) | You are doing bookkeeping, not payment operations | Matching gateway captures against bank settlements, three ways, at the event level |

---

## What works today

| Area | Built | Planned |
|---|---|---|
| Ledger | Double-entry postings in integer minor units, multi-currency totals, reversals, hierarchical rollups, historical balances, statements, SHA-256 state hashing, integrity verifier | — |
| Ingestion | JSONL, CSV and MT940 parsers, schema normalization, deduplication, dead-letter isolation, synthetic workload generator, and an outbox that delivers posted journals to Kafka | Kafka consumer groups, retry topics |
| Reconciliation | Three-way matching across gateway, bank and ledger: exact and fuzzy references, fee tolerance, timestamp windows, partial, aggregated and duplicate settlements, auditable exception resolution | — |
| Replay | Full, date-range and offset scopes, shadow ledger, checkpoints, interrupted-run recovery, hash diffing | — |
| Storage | Atomic in-memory repository, plus a PostgreSQL adapter (`paisa-storage-postgres`) over `sqlx` with a real schema, transactional ingest, a primary-key idempotency gate, duplicate logging and an outbox | Connection pooling tuning, migrations runner beyond the single schema file |
| API | Axum REST with an OpenAPI document at `/v1/openapi.json`, correlation IDs, Prometheus-format metrics, and a Tonic gRPC server for the eight `PaisaEngine` RPCs | Auth, tenant isolation, rate limiting |
| Observability | Counter metrics, structured `tracing` logs, health endpoint, and OTLP/gRPC span export wired through the same registry | OTLP metric export, collector-side sampling policy |
| Dashboard | React + TypeScript + Tailwind control plane over a labelled seeded dataset | — |

## Vision

Paisa-rs is a deterministic financial truth engine. Given identical initial state, event sequence, configuration, rule versions, and engine version, the resulting ledger state is identical. It distinguishes event delivery guarantees from financial posting guarantees and demonstrates effectively-once financial effects through atomic storage guarantees and durable deduplication.

## Technology stack

Built with:

- Rust (2021 edition), Tokio, Axum for the REST API
- Serde, `thiserror`, `clap`, `csv`
- `tracing` for structured logging
- `proptest` for ledger invariant properties, `criterion` for benchmarks
- React + TypeScript + Tailwind CSS + Recharts for the dashboard

Planned, referenced in schemas and design but not wired in yet:

- `sqlx` and PostgreSQL for durable storage (phase 8)
- `rdkafka` for Kafka/Redpanda ingestion (phase 9)
- Tonic for the gRPC surface in `proto/paisa.proto`, and OpenTelemetry for trace export (phase 10)

## Architecture

Cargo workspace with independent crates and clear separation of responsibilities. Dependency direction: core financial logic does not depend on HTTP, Kafka, PostgreSQL, or dashboard implementation details.

Crates & Workspace Layout:

1. `paisa-core` — Shared domain models, types, errors, financial primitives (`Money` in minor units, `Currency`, deterministic UUIDv5 IDs, `AccountType`, `JournalTransaction`, `PaymentEvent`, `BankStatementLine`, `DiscrepancyCategory`, `StateHash`).
2. `paisa-ledger` — Double-entry ledger and journal posting engine with multi-currency totals, reversals, hierarchical rollups, historical queries, statements, SHA-256 state hashing, and integrity verification.
3. `paisa-ingestion` — Event ingestion, schema normalization, validation, JSONL/CSV/MT940 parsers, deduplication, dead-letter isolation, and synthetic workload generator.
4. `paisa-reconciliation` — Three-way matching engine (gateway vs bank vs ledger) with exact, fuzzy Levenshtein, fee-tolerance, timestamp window, aggregated/partial/duplicate settlement detection, and auditable exception resolution.
5. `paisa-replay` — Deterministic shadow-ledger replay engine supporting full/date-range/offset scopes, checkpoints, interrupted recovery, and SHA-256 hash diffing.
6. `paisa-storage` — Atomic event+ledger storage engine, durable idempotency records, transactional outbox, Kafka-compatible `EventBus` topic/offset broker, PostgreSQL schema (`migrations/001_init.sql`), and `docker-compose.yml`.
7. `paisa-observability` — Prometheus exposition metrics, structured `tracing` initialization, latency counters, and component health reporting.
8. `paisa-api` — Axum REST API with OpenAPI spec (`/v1/openapi.json`), gRPC protobuf contract (`proto/paisa.proto`), request correlation IDs, CORS, and seeded demo workspace support.
9. `paisa-cli` — `paisa` CLI binary (`serve`, `replay`, `reconcile`, `generate-fixtures`, `verify-ledger`).
10. `dashboard/` — React + TypeScript + Tailwind CSS + Recharts operations control plane.

## Getting started

Prerequisites:

- Rust toolchain (stable, MSVC on Windows)
- Visual Studio Build Tools with C++ workload
- Node.js 20+ & pnpm (for the Operations Dashboard)
- (Optional, for the storage and delivery tests) PostgreSQL 16 and a Kafka broker. `docker compose up -d` starts both, or point `PAISA_TEST_DATABASE_URL` and `PAISA_TEST_KAFKA` at servers you already run. The collector binary `otelcol-contrib` is only needed for the OTel test.

### 1. Build & Test Rust Workspace

```bash
cargo build --workspace
cargo test --workspace
```

The engine tests need nothing running. Three suites do, and they fail rather than skip when the service is missing, because a storage or delivery test that silently does nothing is worse than no test:

```bash
# PostgreSQL 16 on 127.0.0.1:55432 (or your own, via PAISA_TEST_DATABASE_URL)
cargo test -p paisa-storage-postgres

# A Kafka broker on 127.0.0.1:9092 (or your own, via PAISA_TEST_KAFKA)
cargo test -p paisa-kafka

# A collector listening on 127.0.0.1:4317, started by the test from /tmp/otelcol/otelcol-contrib
cargo test -p paisa-service
```

### 2. Start the Backend REST API (with seeded demo dataset)

```bash
cargo run -p paisa-cli -- serve --host 127.0.0.1 --port 8080 --seed 120
```

### 3. Start the Operations Dashboard

```bash
cd dashboard
pnpm install
pnpm run dev
```

Open `http://127.0.0.1:5173` (proxied to the Rust API at `http://127.0.0.1:8080`).

### 4. CLI Commands

```bash
# Generate synthetic payment JSONL + bank settlement CSV fixtures
cargo run -p paisa-cli -- generate-fixtures --out-dir ./fixtures --count 100

# Replay fixtures in an isolated shadow ledger & verify SHA-256 determinism
cargo run -p paisa-cli -- replay --date 2026-12-05 --source ./fixtures/day-01.jsonl --verify-determinism

# Run three-way reconciliation from CLI
cargo run -p paisa-cli -- reconcile --events ./fixtures/day-01.jsonl --statements ./fixtures/bank-day-01.csv

# Verify double-entry ledger invariants
cargo run -p paisa-cli -- verify-ledger --source ./fixtures/day-01.jsonl
```

## Event ingestion subsystem

Ingestion sources: REST API, JSONL bulk imports, CSV and MT940 bank statements. Kafka *consumption* is not built; the outbox publishes to Kafka, nothing reads back from it yet. Canonical `PaymentEvent` includes event id, idempotency key, source system, payment reference, merchant id, amount in integer minor units, currency, payment status, event type, event timestamp, received timestamp, metadata, schema version.

Supports validation, schema versioning, normalization, duplicate detection, out-of-order events, configurable retry policies, exponential backoff, dead-letter queues, backpressure, consumer concurrency, graceful shutdown. A synthetic event generator produces realistic payment workloads including malformed, duplicated, delayed, and out-of-order events.

## Double-entry ledger engine

Immutable double-entry accounting. Account types: asset, liability, equity, revenue, expense. Debit/credit entries, journal transactions, account balances, posting, reversals, account hierarchy, multi-currency accounting, snapshots, statements, historical balance queries, complete audit history.

Financial calculations use integer minor units with checked arithmetic—never floating point.

Invariants enforced:

1. Every posted journal has equal total debits and credits per currency.
2. Posted journal entries cannot be modified or deleted.
3. Reversals create compensating entries.
4. An idempotency key cannot produce multiple postings within its scope.
5. Account balances derivable from journal entries.
6. Accounts with non-negative constraints cannot become negative.
7. Every posting is atomic.

Database-level constraints complement application validation. An independent ledger integrity verifier recomputes balances from journals.

## Idempotency and transaction consistency

Durable idempotency records, unique DB constraints, atomic event registration + posting, concurrent duplicate handling, retry-safe processing, crash recovery, transactional outbox, Kafka offset coordination with DB commits, duplicate audit logs. Repeated events never create a second posting. Integration tests simulate simultaneous duplicates and crashes.

## Three-way reconciliation

Compares payment gateway transactions, bank statement transactions, and internal ledger entries. Matching strategies: exact reference, exact amount, currency, configurable timestamp tolerance, fuzzy reference, partial settlements, aggregated settlements, fee/tax deductions, duplicate settlement detection, missing transactions, reversed transactions. Each decision records matched IDs, strategy, evidence, confidence score, tolerance, rule version, final status. Exception categories: FULLY_MATCHED, AMOUNT_MISMATCH, REFERENCE_MISMATCH, TIMESTAMP_MISMATCH, MISSING_IN_BANK, MISSING_IN_GATEWAY, MISSING_IN_LEDGER, PARTIAL_SETTLEMENT, DUPLICATE_SETTLEMENT, UNKNOWN_EXCEPTION. Manual resolution via auditable workflow; never silently modify records.

## Deterministic replay

Full-day, date-range, partition, and offset replay; isolated shadow ledger; checkpoints; interrupted replay recovery; state hashing; original vs replayed comparison; diff reports; historical reconstruction.

CLI target:

```bash
paisa replay --date 2026-12-05 --source ./fixtures/day-01.jsonl --verify-determinism
```

Report includes total/successful/duplicate/failed events, journals generated, invariant results, original and replayed state hashes, determinism result. Replay never mutates the original ledger. Uses stable ordering, explicit timestamps, deterministic identifiers, versioned rules.

## Storage: PostgreSQL

`paisa-storage-postgres` implements the same `LedgerRepository` trait as the in-memory engine, so the ledger behaves identically whichever one is behind it. The guarantees that matter live in the database rather than in Rust:

- `payment_events.event_id` is unique, so one gateway event cannot be stored twice.
- `idempotency_keys` has `(scope, key)` as its primary key, and the ingest inserts that row first. Two concurrent ingests of the same payment serialise on it; the loser is written to `duplicate_logs` and returns `Duplicate` instead of posting a second journal.
- The event, its journal, its entries, its idempotency record and its outbox row commit in one transaction, so a crash cannot leave a posted journal with no event behind it.

The migration is `crates/paisa-storage-postgres/migrations/0001_init.sql`. Money is `bigint` minor units everywhere; balances are computed in SQL with the same debit-normal / credit-normal rule the in-memory ledger uses, which the conformance test enforces by comparing both adapters account by account.

## Delivery: the transactional outbox to Kafka

`paisa-kafka` drains committed outbox rows onto the `paisa.ledger.posted` topic. It publishes first and marks the row published second, so a failure between the two leaves the row pending and the next drain delivers it. That at-least-once behaviour on top of the exactly-once database write is the whole reason the outbox exists, and it has its own test: commit, simulate dying before the publish, restart, drain, and the record arrives exactly once.

What is not built: consumer groups, offset commits tied to ledger transactions, retry topics, and backpressure. The crate publishes and reads; it does not yet consume as a service.

## REST and gRPC APIs

REST endpoints:

- POST /v1/events
- POST /v1/statements
- POST /v1/reconcile
- GET /v1/reconcile/:id
- GET /v1/ledger/accounts/:id
- GET /v1/ledger/entries/:id
- GET /v1/ledger/accounts/:id/balance
- POST /v1/replay
- GET /v1/replay/:id
- GET /v1/exceptions
- POST /v1/exceptions/:id/resolve
- GET /v1/metrics
- GET /v1/health

The OpenAPI document is served at `/v1/openapi.json`.

gRPC: `proto/paisa.proto` is compiled by `tonic-build` (with a vendored `protoc`, so no system protobuf is needed) and served by `paisa-grpc`. The service exposes `IngestEvent`, `IngestStatement`, `RunReconciliation`, `GetReconciliation`, `GetAccountBalance`, `RunReplay`, `ResolveException` and `Health`.

Both transports are adapters over the same operations in `paisa-service`, so there is one implementation of each operation and two ways to reach it. The gRPC surface is narrower than REST: the list endpoints (events, journals, accounts, exceptions, overview, demo seed) have no RPC.

Auth, tenant isolation and rate limiting are not built (phase 11); request correlation IDs are.

## Operations dashboard

React + TypeScript control plane: dark-first, charcoal/navy backgrounds, restrained green accents. Screens: Overview, Event Explorer, Ledger Explorer, Reconciliation Workbench, Replay Studio, Performance Lab, System Health. Development uses a clearly labeled seeded demo dataset; no fabricated live stats.

## Observability

Prometheus-format metrics at `/v1/metrics/prometheus`, structured JSON logging via `tracing`, and a health endpoint.

OpenTelemetry: set `OTEL_EXPORTER_OTLP_ENDPOINT` (for example `http://127.0.0.1:4317`) and the service exports spans over OTLP/gRPC — `paisa.ingest_events`, `paisa.run_reconciliation` and `paisa.run_replay`, each carrying its outcome counts as attributes. With no endpoint configured the global tracer is a no-op and nothing leaves the process. OTLP *metric* export is not built; metrics stay on the Prometheus endpoint.

## Roadmap

- [x] Workspace scaffold and core primitives (`paisa-core`: `Money`, `Currency`, deterministic IDs, `JournalTransaction`, `PaymentEvent`, `BankStatementLine`, `StateHash`)
- [x] Ledger posting engine with invariants (`paisa-ledger`: multi-currency balances, reversals, historical snapshots, statements, SHA-256 state hashing, integrity verifier)
- [x] Event ingestion, normalization, and parsers (`paisa-ingestion`: JSONL, CSV, MT940, DLQ, deduplication, synthetic workload generator)
- [x] Storage engine, migrations, and event bus (`paisa-storage`: atomic event+ledger posting, transactional outbox, `EventBus` topic/offset broker, PostgreSQL `migrations/001_init.sql`, `docker-compose.yml`)
- [x] Three-way reconciliation engine (`paisa-reconciliation`: exact, fuzzy Levenshtein, fee-tolerance, timestamp window, aggregated/partial/duplicate settlement detection, auditable exception resolution)
- [x] Deterministic replay engine (`paisa-replay`: isolated shadow ledger, full/date-range/offset scopes, checkpoints, crash recovery, SHA-256 hash & diff verification)
- [x] Observability, REST API, and CLI (`paisa-observability`, `paisa-api`, `paisa-cli`, `proto/paisa.proto`, OpenAPI `/v1/openapi.json`)
- [x] Operations dashboard (`dashboard/`: React + TypeScript + Tailwind CSS + Recharts control plane with Overview, Event Explorer, Ledger Explorer, Reconciliation Workbench, Replay Studio, Performance Lab, System Health)
- [x] Benchmarks and property tests (`proptest` ledger invariants + `criterion` `ledger_bench`)

- [x] PostgreSQL persistence (`paisa-storage-postgres`): `sqlx` adapter behind the existing `LedgerRepository` trait, real schema, transactional ingest, primary-key idempotency gate, duplicate log, outbox. Runtime-checked queries, not compile-time macros; the idempotency gate is the primary key rather than an advisory lock; there is no separate relay worker, `drain_outbox` is called by the process that needs delivery.
- [x] Kafka delivery (`paisa-kafka`): pure-Rust `rskafka` client, publish-then-mark outbox drain, tests against a real single-node KRaft broker including the crash-before-publish case.
- [x] Tonic gRPC and OTLP traces (`paisa-grpc`, `paisa-observability`): `PaisaEngine` served over gRPC from the shared service layer, spans exported over OTLP/gRPC to a real collector.

### Upcoming Phases

- [ ] **Phase 11 — Kafka consumption and retry topics (`paisa-kafka`)**: consumer groups with manual offset commits tied to ledger transactions, exponential-backoff retry topics, backpressure and graceful shutdown.
- [ ] **Phase 11b — OTLP metric export (`paisa-observability`)**: push the existing counters through an OTLP metrics exporter alongside the Prometheus endpoint, with a sampling policy owned by the collector.
- [ ] **Phase 12 — Multi-Tenant Security & Rate Limiting (`paisa-api`)**: Add JWT/API-key auth middleware, strict tenant isolation across accounts/events/reconciliations, token-bucket rate limiting, and role-based approval gates for exception resolution and reversals.
- [ ] **Phase 13 — Chaos, Crash-Recovery & Scale Verification**: Add concurrent duplicate storm tests, mid-transaction crash simulation for outbox/checkpoint recovery, multi-100k event Criterion throughput suites, and containerized deployment manifests.

## Releasing

The crates version together as a set. A tag `vX.Y.Z` publishes all eleven crates in the workspace
at `X.Y.Z`, in dependency order, through `.github/workflows/release.yml`, which authenticates to
crates.io with trusted publishing over OIDC — no API token is stored in the repository, in secrets
or anywhere else.

Two rules the workflow enforces, both strict:

- if any of the eleven manifests disagrees with the tag, the job fails before publishing anything.
  It does not publish the ones that happen to match, because a partial publish is how a set ends up
  at mixed versions with the facade pointing at a version that does not exist yet;
- a crate already on crates.io at that version is skipped, so re-running the tag after a partial
  failure continues where it stopped.

A push to `main` never publishes. The integration suites that need a live Postgres, Kafka or OTel
collector are `#[ignore]`d, so a plain `cargo test` skips them; the integration job in
`.github/workflows/central-ci.yml` provides those services and runs them on every push.

## License

MIT, see [LICENSE](LICENSE).
