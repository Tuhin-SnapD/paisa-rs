//! The operations of the Paisa-rs engine, independent of any transport.
//!
//! The REST API and the gRPC service are both thin adapters over this module: they parse their
//! own request shape, call one method here, and map [`ServiceError`] into their own error type.
//! Business logic lives here once, so the two transports cannot drift apart.

use paisa_core::{
    Account, AccountId, BankStatementLine, CoreError, ExceptionId, JournalTransaction,
    PaymentEvent, ReconciliationId, ReplayId,
};
use paisa_ingestion::{parse_csv_bank_statement, parse_mt940_statement, RawPaymentPayload};
use paisa_observability::{MetricsRegistry, MetricsSnapshot};
use paisa_reconciliation::{
    ExceptionStatus, ReconciliationConfig, ReconciliationEngine, ReconciliationException,
    ReconciliationReport,
};
use paisa_replay::{ReplayConfig, ReplayEngine, ReplayReport, ReplayScope};
use paisa_storage::{IngestOutcome, StorageEngine, StorageError};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug)]
pub enum ServiceError {
    NotFound(String),
    BadRequest(String),
    Conflict(String),
    Internal(String),
    Core(CoreError),
}

impl std::fmt::Display for ServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(m) => write!(f, "not found: {m}"),
            Self::BadRequest(m) => write!(f, "bad request: {m}"),
            Self::Conflict(m) => write!(f, "conflict: {m}"),
            Self::Internal(m) => write!(f, "internal: {m}"),
            Self::Core(e) => write!(f, "{e}"),
        }
    }
}

impl From<CoreError> for ServiceError {
    fn from(e: CoreError) -> Self {
        Self::Core(e)
    }
}

impl From<StorageError> for ServiceError {
    fn from(e: StorageError) -> Self {
        match e {
            StorageError::NotFound(m) => Self::NotFound(m),
            other => Self::Internal(other.to_string()),
        }
    }
}

/// What one ingest call did.
#[derive(Debug, Clone)]
pub struct IngestSummary {
    pub accepted: usize,
    pub duplicates: usize,
    pub outcomes: Vec<IngestOutcome>,
}

/// Parameters for a reconciliation run.
#[derive(Debug, Clone, Default)]
pub struct ReconcileParams {
    pub timestamp_tolerance_secs: Option<i64>,
    pub fee_tolerance_minor: Option<i64>,
    pub max_fuzzy_distance: Option<usize>,
}

/// Parameters for a replay.
#[derive(Debug, Clone, Default)]
pub struct ReplayParams {
    pub source_label: Option<String>,
    pub from_ts: Option<i64>,
    pub to_ts: Option<i64>,
    pub jsonl_payload: Option<String>,
    pub checkpoint_index: Option<usize>,
}

/// Health of the running engine.
#[derive(Debug, Clone, serde::Serialize)]
pub struct HealthSummary {
    pub status: String,
    pub service: String,
    pub version: String,
    pub ledger_integrity_valid: bool,
    pub uptime_secs: u64,
    pub components: Vec<ComponentSummary>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ComponentSummary {
    pub name: String,
    pub status: String,
    pub detail: String,
}

/// An account with its balances, the shape both transports report.
#[derive(Debug, Clone, serde::Serialize)]
pub struct AccountBalance {
    pub account_id: AccountId,
    pub currency: paisa_core::Currency,
    pub balance_minor: i64,
    pub as_of_ts: Option<i64>,
}

#[derive(Clone)]
pub struct LedgerService {
    pub store: Arc<RwLock<StorageEngine>>,
    pub metrics: Arc<MetricsRegistry>,
}

impl LedgerService {
    pub fn new(store: StorageEngine, metrics: Arc<MetricsRegistry>) -> Self {
        Self {
            store: Arc::new(RwLock::new(store)),
            metrics,
        }
    }

    /// Shares an existing store and metrics registry with the caller, so a transport that already
    /// owns them does not end up with two copies of the state.
    pub fn from_parts(store: Arc<RwLock<StorageEngine>>, metrics: Arc<MetricsRegistry>) -> Self {
        Self { store, metrics }
    }

    pub async fn health(&self) -> HealthSummary {
        let store = self.store.read().await;
        let integrity = store.ledger.verify_integrity();
        let snap = self.metrics.snapshot();
        HealthSummary {
            status: if integrity.valid {
                "HEALTHY"
            } else {
                "DEGRADED"
            }
            .to_string(),
            service: "paisa-rs".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            ledger_integrity_valid: integrity.valid,
            uptime_secs: snap.uptime_secs,
            components: vec![
                ComponentSummary {
                    name: "ledger-engine".to_string(),
                    status: if integrity.valid { "UP" } else { "DEGRADED" }.to_string(),
                    detail: format!("{} journals verified", integrity.journals_checked),
                },
                ComponentSummary {
                    name: "storage-outbox".to_string(),
                    status: "UP".to_string(),
                    detail: format!("{} outbox records", store.outbox.len()),
                },
                ComponentSummary {
                    name: "event-bus".to_string(),
                    status: "UP".to_string(),
                    detail: format!("{} topics active", store.event_bus.topics.len()),
                },
                ComponentSummary {
                    name: "reconciliation-engine".to_string(),
                    status: "UP".to_string(),
                    detail: format!("{} runs recorded", store.reconciliation_runs.len()),
                },
            ],
        }
    }

    pub async fn metrics_snapshot(&self) -> MetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Normalizes and ingests raw payment payloads, then flushes the outbox.
    pub async fn ingest_events(
        &self,
        items: Vec<RawPaymentPayload>,
        now_ts: i64,
    ) -> Result<IngestSummary, ServiceError> {
        let mut span = paisa_observability::otlp::start_span("paisa.ingest_events");
        paisa_observability::otlp::record(&mut span, "paisa.batch_size", items.len().to_string());
        let mut store = self.store.write().await;
        let mut accepted = 0usize;
        let mut duplicates = 0usize;
        let mut outcomes = Vec::new();
        for raw in items {
            let ev = raw.normalize(now_ts)?;
            let outcome = store.ingest_and_post_event(ev, now_ts)?;
            match outcome {
                IngestOutcome::Posted { .. } => {
                    accepted += 1;
                    self.metrics
                        .events_ingested_total
                        .fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .journals_posted_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                IngestOutcome::Duplicate { .. } => {
                    duplicates += 1;
                    self.metrics
                        .events_duplicated_total
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            outcomes.push(outcome);
        }
        let _ = store.flush_outbox(now_ts);
        paisa_observability::otlp::record(&mut span, "paisa.accepted", accepted.to_string());
        paisa_observability::otlp::record(&mut span, "paisa.duplicates", duplicates.to_string());
        Ok(IngestSummary {
            accepted,
            duplicates,
            outcomes,
        })
    }

    /// Parses a bank statement in csv, mt940 or json and adds its lines. Returns (parsed, added).
    pub async fn ingest_statement(
        &self,
        format: &str,
        payload: &str,
        source: &str,
    ) -> Result<(usize, usize), ServiceError> {
        let lines: Vec<BankStatementLine> = match format.to_ascii_lowercase().as_str() {
            "csv" => parse_csv_bank_statement(payload, source)
                .map_err(|e| ServiceError::BadRequest(e.to_string()))?,
            "mt940" => parse_mt940_statement(payload, source)
                .map_err(|e| ServiceError::BadRequest(e.to_string()))?,
            "json" => serde_json::from_str(payload)
                .map_err(|e| ServiceError::BadRequest(e.to_string()))?,
            other => {
                return Err(ServiceError::BadRequest(format!(
                    "unsupported statement format: {other}"
                )))
            }
        };
        let parsed = lines.len();
        let mut store = self.store.write().await;
        let added = store.add_bank_lines(lines);
        Ok((parsed, added))
    }

    pub async fn run_reconciliation(
        &self,
        params: ReconcileParams,
        now_ts: i64,
    ) -> Result<ReconciliationReport, ServiceError> {
        let mut span = paisa_observability::otlp::start_span("paisa.run_reconciliation");
        let mut cfg = ReconciliationConfig::default();
        if let Some(t) = params.timestamp_tolerance_secs {
            cfg.timestamp_tolerance_secs = t;
        }
        if let Some(f) = params.fee_tolerance_minor {
            cfg.fee_tolerance_minor = f;
        }
        if let Some(d) = params.max_fuzzy_distance {
            cfg.max_fuzzy_distance = d;
        }
        let run_id = ReconciliationId::new();
        let mut store = self.store.write().await;
        let engine = ReconciliationEngine::new(cfg);
        let report = engine.reconcile(
            &store.events,
            &store.bank_lines,
            &store.ledger,
            run_id,
            now_ts,
        );
        for exc in &report.exceptions {
            let already = store
                .exceptions
                .iter()
                .filter_map(|v| serde_json::from_value::<ReconciliationException>(v.clone()).ok())
                .any(|existing| existing.id == exc.id);
            if !already {
                store.exceptions.push(
                    serde_json::to_value(exc).map_err(|e| ServiceError::Internal(e.to_string()))?,
                );
            }
        }
        store.reconciliation_runs.push(
            serde_json::to_value(&report).map_err(|e| ServiceError::Internal(e.to_string()))?,
        );
        paisa_observability::otlp::record(
            &mut span,
            "paisa.matched",
            report.matched_count.to_string(),
        );
        self.metrics
            .reconciliation_runs_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics.reconciliation_exceptions_open.store(
            count_open_exceptions(&store.exceptions) as u64,
            Ordering::Relaxed,
        );
        Ok(report)
    }

    pub async fn get_reconciliation(&self, id: &str) -> Result<ReconciliationReport, ServiceError> {
        let target: ReconciliationId = id.parse().map_err(|e: CoreError| ServiceError::Core(e))?;
        let store = self.store.read().await;
        store
            .reconciliation_runs
            .iter()
            .filter_map(|v| serde_json::from_value::<ReconciliationReport>(v.clone()).ok())
            .find(|r| r.run_id == target)
            .ok_or_else(|| ServiceError::NotFound(format!("reconciliation run {id} not found")))
    }

    pub async fn account_balance(
        &self,
        id: &str,
        currency: Option<&str>,
        as_of: Option<i64>,
    ) -> Result<AccountBalance, ServiceError> {
        let acc_id: AccountId = id.parse().map_err(|e: CoreError| ServiceError::Core(e))?;
        let store = self.store.read().await;
        let acc: &Account = store
            .ledger
            .accounts
            .get(&acc_id)
            .ok_or(CoreError::AccountNotFound(acc_id))?;
        let currency = match currency {
            Some(c) => c.parse().map_err(|e: CoreError| ServiceError::Core(e))?,
            None => acc.currency,
        };
        let balance_minor = match as_of {
            Some(ts) => store.ledger.balance_at(&acc_id, currency, ts)?,
            None => store.ledger.balance_in(&acc_id, currency)?,
        };
        Ok(AccountBalance {
            account_id: acc_id,
            currency,
            balance_minor,
            as_of_ts: as_of,
        })
    }

    pub async fn run_replay(
        &self,
        params: ReplayParams,
        now_ts: i64,
    ) -> Result<ReplayReport, ServiceError> {
        let mut span = paisa_observability::otlp::start_span("paisa.run_replay");
        let replay_id = ReplayId::new();
        let engine = ReplayEngine::new(ReplayConfig::default());
        let mut store = self.store.write().await;
        let scope = match (params.from_ts, params.to_ts) {
            (Some(f), Some(t)) => ReplayScope::DateRange {
                from_ts: f,
                to_ts: t,
            },
            _ => ReplayScope::Full,
        };
        let label = params
            .source_label
            .unwrap_or_else(|| "active-event-log".to_string());
        let report = if let Some(jsonl) = params.jsonl_payload {
            engine.replay_jsonl(replay_id, label, scope, &jsonl, Some(&store.ledger), now_ts)
        } else if let Some(cp) = params.checkpoint_index {
            engine.replay_from_checkpoint(
                replay_id,
                label,
                &store.events,
                cp,
                Some(&store.ledger),
                now_ts,
            )
        } else {
            engine.replay_events(
                replay_id,
                label,
                scope,
                &store.events,
                Some(&store.ledger),
                now_ts,
            )
        };
        store.replay_runs.push(
            serde_json::to_value(&report).map_err(|e| ServiceError::Internal(e.to_string()))?,
        );
        paisa_observability::otlp::record(
            &mut span,
            "paisa.deterministic",
            report.deterministic.to_string(),
        );
        self.metrics
            .replay_runs_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(report)
    }

    pub async fn resolve_exception(
        &self,
        id: &str,
        resolved_by: String,
        note: String,
        ignore: bool,
        now_ts: i64,
    ) -> Result<ReconciliationException, ServiceError> {
        let exc_id: ExceptionId = id.parse().map_err(|e: CoreError| ServiceError::Core(e))?;
        let mut store = self.store.write().await;
        let mut typed: Vec<ReconciliationException> = store
            .exceptions
            .iter()
            .filter_map(|v| serde_json::from_value::<ReconciliationException>(v.clone()).ok())
            .collect();
        let updated = ReconciliationEngine::resolve_exception(
            &mut typed,
            exc_id,
            resolved_by,
            note,
            ignore,
            now_ts,
        )
        .map_err(|e| ServiceError::BadRequest(e.to_string()))?;
        store.exceptions = typed
            .into_iter()
            .filter_map(|e| serde_json::to_value(e).ok())
            .collect();
        self.metrics.reconciliation_exceptions_open.store(
            count_open_exceptions(&store.exceptions) as u64,
            Ordering::Relaxed,
        );
        Ok(updated)
    }

    pub async fn list_events(&self) -> Vec<PaymentEvent> {
        self.store.read().await.events.clone()
    }

    pub async fn list_bank_lines(&self) -> Vec<BankStatementLine> {
        self.store.read().await.bank_lines.clone()
    }

    pub async fn list_accounts(&self) -> Vec<Account> {
        self.store
            .read()
            .await
            .ledger
            .accounts
            .values()
            .cloned()
            .collect()
    }

    pub async fn list_journals(&self) -> Vec<JournalTransaction> {
        self.store.read().await.ledger.journals.clone()
    }
}

/// Counts exceptions still open in the stored representation.
pub fn count_open_exceptions(raw_list: &[serde_json::Value]) -> usize {
    raw_list
        .iter()
        .filter_map(|v| serde_json::from_value::<ReconciliationException>(v.clone()).ok())
        .filter(|e| e.status == ExceptionStatus::Open)
        .count()
}
