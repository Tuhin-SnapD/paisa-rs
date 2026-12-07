# Paisa-rs

Paisa-rs is a production-inspired, high-performance financial reconciliation and double-entry ledger engine written in Rust. It ingests payment events from multiple sources, normalizes them, records financial transactions through an immutable double-entry ledger, reconciles gateway transactions against bank settlements, identifies discrepancies, and allows complete deterministic replay of financial history.

Core guarantee: every accepted financial event is traceable, every posted journal is balanced, every duplicate is handled safely, and every financial state is reproducible.

## Vision

Paisa-rs is a deterministic financial truth engine. Given identical initial state, event sequence, configuration, rule versions, and engine version, the resulting ledger state is identical. It distinguishes event delivery guarantees from financial posting guarantees and demonstrates effectively-once financial effects through transactional database guarantees and durable deduplication.

## Technology stack

- Rust (primary language)
- Tokio (async runtime)
- Axum (REST APIs)
- Tonic (gRPC)
- SQLx (database access)
- PostgreSQL (persistent storage)
- rdkafka (Kafka integration)
- Serde (serialization)
- Proptest (property-based testing)
- Criterion (benchmarking)
- Tracing (structured logging)
- Prometheus (metrics)
- OpenTelemetry (distributed tracing)
- Docker Compose (local infrastructure)
- React + TypeScript (operations dashboard)
- Tailwind CSS (styling)
- Recharts (analytics visualizations)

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
- (Optional) Docker for PostgreSQL 16 + Redpanda/Kafka (`docker compose up -d`)

### 1. Build & Test Rust Workspace

```bash
cargo build --workspace
cargo test --workspace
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

Ingestion sources: Kafka topics, REST API, CSV bank statements, MT940 bank statements, JSONL bulk imports. Canonical `PaymentEvent` includes event id, idempotency key, source system, payment reference, merchant id, amount in integer minor units, currency, payment status, event type, event timestamp, received timestamp, metadata, schema version.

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

Equivalent gRPC services. OpenAPI docs, protobuf definitions, validation, pagination, structured errors, auth-ready middleware, tenant isolation, rate limiting, request correlation IDs.

## Operations dashboard

React + TypeScript control plane: dark-first, charcoal/navy backgrounds, restrained green accents. Screens: Overview, Event Explorer, Ledger Explorer, Reconciliation Workbench, Replay Studio, Performance Lab, System Health. Development uses a clearly labeled seeded demo dataset; no fabricated live stats.

## Observability

Prometheus metrics, structured JSON logging, OpenTelemetry tracing, distributed trace correlation, health checks.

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

### Upcoming Phases

- [ ] **Phase 8 — Live PostgreSQL & SQLx Persistence (`paisa-storage`)**: Implement `PostgresRepository` backed by `sqlx` connection pools, compile-time checked queries against `migrations/001_init.sql`, advisory locks for concurrent idempotency, and automated outbox relay workers.
- [ ] **Phase 9 — Kafka / Redpanda Streaming Integration (`paisa-kafka`)**: Wire `rdkafka` consumer groups with manual offset commits tied to DB ledger transactions, exponential-backoff retry topics, backpressure controls, and graceful shutdown hooks.
- [ ] **Phase 10 — Tonic gRPC Server & OpenTelemetry OTLP (`paisa-grpc`, `paisa-observability`)**: Compile `proto/paisa.proto` via `tonic-build`, expose the `PaisaEngine` gRPC service alongside Axum REST, and export distributed spans/metrics via OpenTelemetry OTLP.
- [ ] **Phase 11 — Multi-Tenant Security & Rate Limiting (`paisa-api`)**: Add JWT/API-key auth middleware, strict tenant isolation across accounts/events/reconciliations, token-bucket rate limiting, and role-based approval gates for exception resolution and reversals.
- [ ] **Phase 12 — Chaos, Crash-Recovery & Scale Verification**: Add concurrent duplicate storm tests, mid-transaction crash simulation for outbox/checkpoint recovery, multi-100k event Criterion throughput suites, and containerized deployment manifests.

## License

MIT (placeholder).
