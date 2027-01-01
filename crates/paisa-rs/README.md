# paisa-rs

A double-entry ledger and three-way reconciliation engine in Rust: ingest payment events, post
balanced journals, match gateway transactions against bank settlements, and replay the whole history
to prove it is deterministic.

This crate is the published entry point. It re-exports the workspace's library crates and ships the
`paisa` binary.

```console
cargo install paisa-rs
paisa --help
```

**Status: phases 1-7 are built and run in memory against fixtures.** The ledger, ingestion parsers,
three-way reconciliation, deterministic replay, REST API, CLI and dashboard all work against an
in-process repository seeded from fixtures. PostgreSQL persistence, Kafka/Redpanda streaming, a
gRPC server and OpenTelemetry export are designed but **not implemented**: the schema and the proto
contract describe that work, they are not running code.

Full documentation, the architecture and the current limitations are in the
[repository](https://github.com/Tuhin-SnapD/paisa-rs).
