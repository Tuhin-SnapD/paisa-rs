# paisa-core

Core types for Paisa-rs: money, accounts, journal entries, payment events, bank statement lines,
discrepancy categories and state hashes. This is the library the rest of the workspace builds on.

Part of [Paisa-rs](https://github.com/Tuhin-SnapD/paisa-rs), a double-entry ledger and three-way
reconciliation engine in Rust.

**Status:** phases 1-7 of the project are built and run in memory against fixtures. PostgreSQL
persistence, Kafka streaming, a gRPC server and OpenTelemetry export are designed, not implemented.
