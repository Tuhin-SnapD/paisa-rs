# paisa-cli

The `paisa` command: ingest payment events, post balanced journals, reconcile gateway transactions
against bank settlements, and replay history to prove the result is deterministic.

Part of [Paisa-rs](https://github.com/Tuhin-SnapD/paisa-rs).

**Status:** phases 1-7 are built and run in memory against fixtures. PostgreSQL persistence, Kafka
streaming, a gRPC server and OpenTelemetry export are designed, not implemented.
