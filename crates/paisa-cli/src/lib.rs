use clap::{Parser, Subcommand};
use paisa_core::{ReconciliationId, ReplayId};
use paisa_ingestion::{parse_csv_bank_statement, SyntheticWorkloadGenerator};
use paisa_observability::init_tracing;
use paisa_reconciliation::ReconciliationEngine;
use paisa_replay::{ReplayEngine, ReplayScope};
use paisa_storage::StorageEngine;
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "paisa",
    version,
    about = "Paisa-rs deterministic financial reconciliation & double-entry ledger CLI"
)]
pub struct Cli {
    #[arg(long, default_value_t = false)]
    pub json_logs: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Start the Paisa-rs HTTP REST API server
    Serve {
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        #[arg(long, default_value_t = 8080)]
        port: u16,
        /// Seed realistic demo events, bank lines, reconciliation, and replay on startup (0 to start empty)
        #[arg(long, default_value_t = 120)]
        seed: usize,
    },
    /// Deterministically replay an event log into an isolated shadow ledger
    Replay {
        #[arg(long)]
        date: Option<String>,
        #[arg(long)]
        source: PathBuf,
        #[arg(long, default_value_t = false)]
        verify_determinism: bool,
    },
    /// Run three-way reconciliation against JSONL events and CSV bank statement
    Reconcile {
        #[arg(long)]
        events: PathBuf,
        #[arg(long)]
        statements: PathBuf,
    },
    /// Generate deterministic fixture files (JSONL payment events + CSV bank statements)
    GenerateFixtures {
        #[arg(long, default_value = "./fixtures")]
        out_dir: PathBuf,
        #[arg(long, default_value_t = 100)]
        count: usize,
    },
    /// Verify ledger invariants on a JSONL event source
    VerifyLedger {
        #[arg(long)]
        source: PathBuf,
    },
}

pub async fn run_cli() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    init_tracing(cli.json_logs);

    match cli.command {
        Commands::Serve { host, port, seed } => {
            let seed_opt = if seed > 0 { Some(seed) } else { None };
            paisa_api::serve_http(&host, port, seed_opt).await?;
        }
        Commands::Replay {
            date,
            source,
            verify_determinism,
        } => {
            let raw = std::fs::read_to_string(&source)?;
            let now_ts = chrono::Utc::now().timestamp();
            let mut store = StorageEngine::new();
            let _ = store.ingest_jsonl_and_post(&raw, now_ts)?;

            let engine = ReplayEngine::default();
            let label = format!(
                "{}{}",
                source.display(),
                date.as_deref()
                    .map(|d| format!(" ({d})"))
                    .unwrap_or_default()
            );
            let ref_ledger = if verify_determinism {
                Some(&store.ledger)
            } else {
                None
            };
            let report = engine.replay_jsonl(
                ReplayId::new(),
                label,
                ReplayScope::Full,
                &raw,
                ref_ledger,
                now_ts,
            );
            println!("{}", serde_json::to_string_pretty(&report)?);
            if verify_determinism && !report.deterministic {
                return Err("determinism verification failed".into());
            }
        }
        Commands::Reconcile { events, statements } => {
            let ev_raw = std::fs::read_to_string(&events)?;
            let stmt_raw = std::fs::read_to_string(&statements)?;
            let now_ts = chrono::Utc::now().timestamp();

            let mut store = StorageEngine::new();
            let _ = store.ingest_jsonl_and_post(&ev_raw, now_ts)?;
            let bank_lines = parse_csv_bank_statement(&stmt_raw, "cli_csv")?;
            store.add_bank_lines(bank_lines);

            let engine = ReconciliationEngine::default();
            let report = engine.reconcile(
                &store.events,
                &store.bank_lines,
                &store.ledger,
                ReconciliationId::new(),
                now_ts,
            );
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::GenerateFixtures { out_dir, count } => {
            std::fs::create_dir_all(&out_dir)?;
            let ds = SyntheticWorkloadGenerator::generate(count, 1_764_900_000);
            let events_path = out_dir.join("day-01.jsonl");
            let bank_path = out_dir.join("bank-day-01.csv");
            std::fs::write(&events_path, ds.raw_jsonl)?;
            std::fs::write(&bank_path, ds.bank_csv)?;
            println!(
                "Generated {} events -> {} and {} bank lines -> {}",
                ds.events.len(),
                events_path.display(),
                ds.bank_lines.len(),
                bank_path.display()
            );
        }
        Commands::VerifyLedger { source } => {
            let raw = std::fs::read_to_string(&source)?;
            let now_ts = chrono::Utc::now().timestamp();
            let mut store = StorageEngine::new();
            let (posted, dups, dlq) = store.ingest_jsonl_and_post(&raw, now_ts)?;
            let integrity = store.ledger.verify_integrity();
            let hash = store.ledger.state_hash();
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "posted": posted,
                    "duplicates": dups,
                    "dead_letters": dlq,
                    "integrity": integrity,
                    "state_hash": hash,
                }))?
            );
            if !integrity.valid {
                return Err("ledger integrity verification failed".into());
            }
        }
    }
    Ok(())
}
