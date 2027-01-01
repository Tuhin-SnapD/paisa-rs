//! Paisa-rs: a double-entry ledger and three-way reconciliation engine.
//!
//! This crate is the published entry point. It re-exports the workspace's library crates so that
//! `use paisa::…` reaches them, and ships the `paisa` binary.
//!
//! **Status:** phases 1-7 are built and proven. PostgreSQL persistence, Kafka outbox streaming, a
//! gRPC server and OpenTelemetry export are implemented and tested; the integration suites that
//! need live services are `#[ignore]`d by default and run with `--ignored`.
//!
//! Types live where they are defined: `core` holds `Account`, `Money`, the ids and journal entries,
//! and `ledger` holds `Ledger`.

pub use paisa_core as core;
pub use paisa_ingestion as ingestion;
pub use paisa_ledger as ledger;
pub use paisa_observability as observability;
pub use paisa_reconciliation as reconciliation;
pub use paisa_replay as replay;
pub use paisa_storage as storage;

/// The command-line front end, for callers that want to run the same entry point the binary uses.
pub use paisa_cli as cli;

/// Runs the `paisa` command line, returning the process exit code.
pub async fn run() -> i32 {
    match paisa_cli::run_cli().await {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("paisa error: {err}");
            1
        }
    }
}
