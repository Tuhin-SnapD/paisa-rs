//! Paisa-rs: a double-entry ledger and three-way reconciliation engine.
//!
//! This crate is the published entry point. It re-exports the workspace's library crates so that
//! `use paisa::…` reaches them, and ships the `paisa` binary.
//!
//! **Status:** phases 1-7 of the project are built and run in memory against fixtures. PostgreSQL
//! persistence, Kafka streaming, a gRPC server and OpenTelemetry export are designed, not
//! implemented.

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
