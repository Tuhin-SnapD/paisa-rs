use axum::{
    extract::{Path, Query, Request, State},
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use paisa_core::*;
use paisa_ingestion::{
    parse_csv_bank_statement, parse_mt940_statement, RawPaymentPayload, SyntheticWorkloadGenerator,
};
use paisa_observability::{ComponentHealth, HealthReport, MetricsRegistry};
use paisa_reconciliation::{
    ExceptionStatus, ReconciliationConfig, ReconciliationEngine, ReconciliationException,
    ReconciliationReport,
};
use paisa_replay::{ReplayConfig, ReplayEngine, ReplayReport, ReplayScope};
use paisa_storage::{IngestOutcome, StorageEngine, StorageError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;
use tower_http::cors::CorsLayer;
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<RwLock<StorageEngine>>,
    pub metrics: Arc<MetricsRegistry>,
    pub seeded_demo: bool,
}

impl AppState {
    pub fn new(seeded_count: Option<usize>) -> Self {
        let mut store = StorageEngine::new();
        let metrics = Arc::new(MetricsRegistry::new());
        let seeded_demo = if let Some(count) = seeded_count {
            seed_demo_data(&mut store, &metrics, count);
            true
        } else {
            false
        };
        Self {
            store: Arc::new(RwLock::new(store)),
            metrics,
            seeded_demo,
        }
    }
}

/// Seeds a deterministic, clearly labeled demo dataset (events, bank statement lines,
/// initial three-way reconciliation run, and initial deterministic replay).
pub fn seed_demo_data(store: &mut StorageEngine, metrics: &MetricsRegistry, count: usize) {
    let base_ts = 1_764_900_000;
    let ds = SyntheticWorkloadGenerator::generate(count, base_ts);
    let (posted, dups, dlq) = store
        .ingest_jsonl_and_post(&ds.raw_jsonl, base_ts + 3_600)
        .unwrap_or((0, 0, 0));
    let _ = store.add_bank_lines(ds.bank_lines.clone());
    let _ = store.flush_outbox(base_ts + 3_610);

    metrics
        .events_ingested_total
        .fetch_add(posted as u64, Ordering::Relaxed);
    metrics
        .events_duplicated_total
        .fetch_add(dups as u64, Ordering::Relaxed);
    metrics
        .events_dlq_total
        .fetch_add(dlq as u64, Ordering::Relaxed);
    metrics
        .journals_posted_total
        .fetch_add(posted as u64, Ordering::Relaxed);

    // Run initial 3-way reconciliation
    let recon_engine = ReconciliationEngine::default();
    let run_id = ReconciliationId::deterministic(&format!(
        "demo-recon-{count}-{}",
        store.reconciliation_runs.len() + 1
    ));
    let report = recon_engine.reconcile(
        &store.events,
        &store.bank_lines,
        &store.ledger,
        run_id,
        base_ts + 4_000,
    );
    for exc in &report.exceptions {
        if let Ok(v) = serde_json::to_value(exc) {
            store.exceptions.push(v);
        }
    }
    if let Ok(v) = serde_json::to_value(&report) {
        store.reconciliation_runs.push(v);
    }
    metrics
        .reconciliation_runs_total
        .fetch_add(1, Ordering::Relaxed);
    metrics.reconciliation_exceptions_open.store(
        count_open_exceptions(&store.exceptions) as u64,
        Ordering::Relaxed,
    );

    // Run initial deterministic replay verification
    let replay_engine = ReplayEngine::default();
    let replay_id = ReplayId::deterministic(&format!(
        "demo-replay-{count}-{}",
        store.replay_runs.len() + 1
    ));
    let replay_report = replay_engine.replay_events(
        replay_id,
        "seeded-demo-dataset",
        ReplayScope::Full,
        &store.events,
        Some(&store.ledger),
        base_ts + 4_500,
    );
    if let Ok(v) = serde_json::to_value(&replay_report) {
        store.replay_runs.push(v);
    }
    metrics.replay_runs_total.fetch_add(1, Ordering::Relaxed);
}

fn count_open_exceptions(raw_list: &[serde_json::Value]) -> usize {
    raw_list
        .iter()
        .filter_map(|v| serde_json::from_value::<ReconciliationException>(v.clone()).ok())
        .filter(|e| e.status == ExceptionStatus::Open)
        .count()
}

#[derive(Debug, Serialize)]
pub struct ApiErrorBody {
    pub error: String,
    pub code: String,
}

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "BAD_REQUEST",
            message: msg.into(),
        }
    }
    pub fn not_found(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "NOT_FOUND",
            message: msg.into(),
        }
    }
    pub fn conflict(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "CONFLICT",
            message: msg.into(),
        }
    }
    pub fn internal(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "INTERNAL_ERROR",
            message: msg.into(),
        }
    }
}

impl From<CoreError> for ApiError {
    fn from(e: CoreError) -> Self {
        match e {
            CoreError::AccountNotFound(_) | CoreError::JournalNotFound(_) => {
                Self::not_found(e.to_string())
            }
            CoreError::DuplicateIdempotency | CoreError::AlreadyReversed(_) => {
                Self::conflict(e.to_string())
            }
            _ => Self::bad_request(e.to_string()),
        }
    }
}

impl From<StorageError> for ApiError {
    fn from(e: StorageError) -> Self {
        match e {
            StorageError::Core(c) => c.into(),
            StorageError::NotFound(m) => Self::not_found(m),
            _ => Self::internal(e.to_string()),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ApiErrorBody {
                error: self.message,
                code: self.code.to_string(),
            }),
        )
            .into_response()
    }
}

pub fn build_router(state: AppState) -> Router {
    let metrics_state = state.clone();
    Router::new()
        .route("/v1/health", get(get_health))
        .route("/v1/overview", get(get_overview))
        .route("/v1/metrics", get(get_metrics))
        .route("/v1/metrics/prometheus", get(get_prometheus_metrics))
        .route("/v1/openapi.json", get(get_openapi))
        .route("/v1/events", post(post_events).get(list_events))
        .route("/v1/statements", post(post_statements).get(list_statements))
        .route(
            "/v1/reconcile",
            post(post_reconcile).get(list_reconcile_runs),
        )
        .route("/v1/reconcile/{id}", get(get_reconcile_run))
        .route("/v1/ledger/accounts", get(list_accounts))
        .route("/v1/ledger/accounts/{id}", get(get_account_detail))
        .route("/v1/ledger/accounts/{id}/balance", get(get_account_balance))
        .route("/v1/ledger/entries/{id}", get(get_journal_entry))
        .route("/v1/ledger/journals", get(list_journals))
        .route("/v1/ledger/integrity", get(get_ledger_integrity))
        .route("/v1/replay", post(post_replay).get(list_replays))
        .route("/v1/replay/{id}", get(get_replay))
        .route("/v1/exceptions", get(list_exceptions))
        .route("/v1/exceptions/{id}/resolve", post(resolve_exception))
        .route("/v1/demo/seed", post(post_demo_seed))
        .layer(middleware::from_fn_with_state(
            metrics_state,
            observability_middleware,
        ))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn observability_middleware(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let start = Instant::now();
    let req_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(String::from)
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    req.headers_mut().insert(
        header::HeaderName::from_static("x-request-id"),
        HeaderValue::from_str(&req_id).unwrap_or_else(|_| HeaderValue::from_static("req")),
    );

    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let mut res = next.run(req).await;

    let elapsed_us = start.elapsed().as_micros() as u64;
    let is_error = res.status().is_client_error() || res.status().is_server_error();
    state.metrics.record_http_request(elapsed_us, is_error);

    if let Ok(val) = HeaderValue::from_str(&req_id) {
        res.headers_mut().insert("x-request-id", val);
    }

    tracing::info!(
        request_id = %req_id,
        method = %method,
        path = %path,
        status = res.status().as_u16(),
        latency_us = elapsed_us,
        "http request completed"
    );

    res
}

async fn get_health(State(state): State<AppState>) -> Json<HealthReport> {
    let store = state.store.read().await;
    let integrity = store.ledger.verify_integrity();
    let snap = state.metrics.snapshot();

    Json(HealthReport {
        status: if integrity.valid {
            "HEALTHY".to_string()
        } else {
            "DEGRADED".to_string()
        },
        service: "paisa-rs".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        ledger_integrity_valid: integrity.valid,
        uptime_secs: snap.uptime_secs,
        components: vec![
            ComponentHealth {
                name: "ledger-engine".to_string(),
                status: if integrity.valid { "UP" } else { "DEGRADED" }.to_string(),
                detail: format!("{} journals verified", integrity.journals_checked),
            },
            ComponentHealth {
                name: "storage-outbox".to_string(),
                status: "UP".to_string(),
                detail: format!("{} outbox records", store.outbox.len()),
            },
            ComponentHealth {
                name: "event-bus".to_string(),
                status: "UP".to_string(),
                detail: format!("{} topics active", store.event_bus.topics.len()),
            },
            ComponentHealth {
                name: "reconciliation-engine".to_string(),
                status: "UP".to_string(),
                detail: format!("{} runs recorded", store.reconciliation_runs.len()),
            },
        ],
    })
}

#[derive(Serialize)]
struct OverviewResponse {
    dataset_mode: String,
    total_events: usize,
    total_journals: usize,
    total_bank_lines: usize,
    duplicates_prevented: usize,
    dead_letters: usize,
    open_exceptions: usize,
    matched_rate_pct: f64,
    ledger_integrity_valid: bool,
    state_hash: StateHash,
    currency_volumes: BTreeMap<String, i64>,
    category_breakdown: BTreeMap<String, usize>,
    latest_reconciliation: Option<ReconciliationReport>,
    latest_replay: Option<ReplayReport>,
    metrics: paisa_observability::MetricsSnapshot,
}

async fn get_overview(State(state): State<AppState>) -> Json<OverviewResponse> {
    let store = state.store.read().await;
    let integrity = store.ledger.verify_integrity();
    let state_hash = store.ledger.state_hash();
    let mut currency_volumes: BTreeMap<String, i64> = BTreeMap::new();
    for ev in &store.events {
        *currency_volumes
            .entry(ev.currency.code().to_string())
            .or_insert(0) += ev.amount_minor;
    }

    let latest_reconciliation = store
        .reconciliation_runs
        .last()
        .and_then(|v| serde_json::from_value::<ReconciliationReport>(v.clone()).ok());
    let latest_replay = store
        .replay_runs
        .last()
        .and_then(|v| serde_json::from_value::<ReplayReport>(v.clone()).ok());

    let (matched_rate_pct, category_breakdown) = if let Some(ref r) = latest_reconciliation {
        let denom = r.decisions.len().max(1) as f64;
        (
            ((r.matched_count as f64 / denom) * 1000.0).round() / 10.0,
            r.category_counts.clone(),
        )
    } else {
        (100.0, BTreeMap::new())
    };

    Json(OverviewResponse {
        dataset_mode: if state.seeded_demo {
            "SEEDED_DEMO".to_string()
        } else {
            "LIVE_EMPTY".to_string()
        },
        total_events: store.events.len(),
        total_journals: store.ledger.journals.len(),
        total_bank_lines: store.bank_lines.len(),
        duplicates_prevented: store.duplicate_logs.len(),
        dead_letters: store.dead_letters.len(),
        open_exceptions: count_open_exceptions(&store.exceptions),
        matched_rate_pct,
        ledger_integrity_valid: integrity.valid,
        state_hash,
        currency_volumes,
        category_breakdown,
        latest_reconciliation,
        latest_replay,
        metrics: state.metrics.snapshot(),
    })
}

async fn get_metrics(State(state): State<AppState>) -> Json<paisa_observability::MetricsSnapshot> {
    Json(state.metrics.snapshot())
}

async fn get_prometheus_metrics(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics.render_prometheus(),
    )
}

#[derive(Deserialize)]
#[serde(untagged)]
enum IngestEventRequest {
    Single(Box<RawPaymentPayload>),
    Batch { events: Vec<RawPaymentPayload> },
}

#[derive(Serialize)]
struct IngestEventsResponse {
    accepted: usize,
    duplicates: usize,
    outcomes: Vec<IngestOutcome>,
}

async fn post_events(
    State(state): State<AppState>,
    Json(payload): Json<IngestEventRequest>,
) -> Result<(StatusCode, Json<IngestEventsResponse>), ApiError> {
    let items = match payload {
        IngestEventRequest::Single(one) => vec![*one],
        IngestEventRequest::Batch { events } => events,
    };
    let now_ts = Utc::now().timestamp();
    let mut store = state.store.write().await;
    let mut accepted = 0usize;
    let mut duplicates = 0usize;
    let mut outcomes = Vec::new();

    for raw in items {
        let ev = raw.normalize(now_ts)?;
        let outcome = store.ingest_and_post_event(ev, now_ts)?;
        match outcome {
            IngestOutcome::Posted { .. } => {
                accepted += 1;
                state
                    .metrics
                    .events_ingested_total
                    .fetch_add(1, Ordering::Relaxed);
                state
                    .metrics
                    .journals_posted_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            IngestOutcome::Duplicate { .. } => {
                duplicates += 1;
                state
                    .metrics
                    .events_duplicated_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        outcomes.push(outcome);
    }
    let _ = store.flush_outbox(now_ts);

    Ok((
        StatusCode::CREATED,
        Json(IngestEventsResponse {
            accepted,
            duplicates,
            outcomes,
        }),
    ))
}

#[derive(Deserialize)]
struct EventsQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    currency: Option<String>,
    q: Option<String>,
}

#[derive(Serialize)]
struct EventsListResponse {
    total: usize,
    duplicates_total: usize,
    dlq_total: usize,
    items: Vec<PaymentEvent>,
    dead_letters: Vec<paisa_ingestion::DeadLetterRecord>,
    duplicate_logs: Vec<paisa_ingestion::DuplicateRecord>,
}

async fn list_events(
    State(state): State<AppState>,
    Query(query): Query<EventsQuery>,
) -> Json<EventsListResponse> {
    let store = state.store.read().await;
    let q_lower = query.q.as_deref().map(|s| s.to_ascii_lowercase());
    let ccy_upper = query.currency.as_deref().map(|s| s.to_ascii_uppercase());

    let filtered: Vec<PaymentEvent> = store
        .events
        .iter()
        .filter(|e| {
            ccy_upper
                .as_ref()
                .is_none_or(|c| e.currency.code() == c.as_str())
        })
        .filter(|e| {
            q_lower.as_ref().is_none_or(|q| {
                e.payment_ref.to_ascii_lowercase().contains(q)
                    || e.merchant_id.to_ascii_lowercase().contains(q)
                    || e.idempotency_key.to_ascii_lowercase().contains(q)
            })
        })
        .cloned()
        .collect();

    let total = filtered.len();
    let offset = query.offset.unwrap_or(0);
    let limit = query.limit.unwrap_or(100).min(500);
    let items = filtered.into_iter().skip(offset).take(limit).collect();

    Json(EventsListResponse {
        total,
        duplicates_total: store.duplicate_logs.len(),
        dlq_total: store.dead_letters.len(),
        items,
        dead_letters: store.dead_letters.clone(),
        duplicate_logs: store.duplicate_logs.clone(),
    })
}

#[derive(Deserialize)]
struct IngestStatementRequest {
    #[serde(default = "default_csv_fmt")]
    format: String,
    #[serde(default = "default_stmt_src")]
    source: String,
    payload: String,
}

fn default_csv_fmt() -> String {
    "csv".to_string()
}
fn default_stmt_src() -> String {
    "bank_upload".to_string()
}

#[derive(Serialize)]
struct IngestStatementResponse {
    lines_parsed: usize,
    lines_added: usize,
}

async fn post_statements(
    State(state): State<AppState>,
    Json(req): Json<IngestStatementRequest>,
) -> Result<(StatusCode, Json<IngestStatementResponse>), ApiError> {
    let lines = match req.format.to_ascii_lowercase().as_str() {
        "csv" => parse_csv_bank_statement(&req.payload, &req.source)
            .map_err(|e| ApiError::bad_request(e.to_string()))?,
        "mt940" => parse_mt940_statement(&req.payload, &req.source)
            .map_err(|e| ApiError::bad_request(e.to_string()))?,
        "json" => serde_json::from_str::<Vec<BankStatementLine>>(&req.payload)
            .map_err(|e| ApiError::bad_request(e.to_string()))?,
        other => {
            return Err(ApiError::bad_request(format!(
                "unsupported statement format: {other}"
            )))
        }
    };
    let parsed = lines.len();
    let mut store = state.store.write().await;
    let added = store.add_bank_lines(lines);
    Ok((
        StatusCode::CREATED,
        Json(IngestStatementResponse {
            lines_parsed: parsed,
            lines_added: added,
        }),
    ))
}

async fn list_statements(State(state): State<AppState>) -> Json<Vec<BankStatementLine>> {
    let store = state.store.read().await;
    Json(store.bank_lines.clone())
}

#[derive(Deserialize, Default)]
struct RunReconcileRequest {
    #[serde(default)]
    timestamp_tolerance_secs: Option<i64>,
    #[serde(default)]
    fee_tolerance_minor: Option<i64>,
    #[serde(default)]
    max_fuzzy_distance: Option<usize>,
}

async fn post_reconcile(
    State(state): State<AppState>,
    req: Option<Json<RunReconcileRequest>>,
) -> Result<(StatusCode, Json<ReconciliationReport>), ApiError> {
    let params = req.map(|r| r.0).unwrap_or_default();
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

    let now_ts = Utc::now().timestamp();
    let run_id = ReconciliationId::new();
    let mut store = state.store.write().await;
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
            store
                .exceptions
                .push(serde_json::to_value(exc).map_err(|e| ApiError::internal(e.to_string()))?);
        }
    }
    store
        .reconciliation_runs
        .push(serde_json::to_value(&report).map_err(|e| ApiError::internal(e.to_string()))?);

    state
        .metrics
        .reconciliation_runs_total
        .fetch_add(1, Ordering::Relaxed);
    state.metrics.reconciliation_exceptions_open.store(
        count_open_exceptions(&store.exceptions) as u64,
        Ordering::Relaxed,
    );

    Ok((StatusCode::CREATED, Json(report)))
}

async fn list_reconcile_runs(State(state): State<AppState>) -> Json<Vec<ReconciliationReport>> {
    let store = state.store.read().await;
    let runs = store
        .reconciliation_runs
        .iter()
        .filter_map(|v| serde_json::from_value::<ReconciliationReport>(v.clone()).ok())
        .collect();
    Json(runs)
}

async fn get_reconcile_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ReconciliationReport>, ApiError> {
    let target: ReconciliationId = id.parse()?;
    let store = state.store.read().await;
    store
        .reconciliation_runs
        .iter()
        .filter_map(|v| serde_json::from_value::<ReconciliationReport>(v.clone()).ok())
        .find(|r| r.run_id == target)
        .map(Json)
        .ok_or_else(|| ApiError::not_found(format!("reconciliation run {id} not found")))
}

#[derive(Serialize)]
struct AccountSummary {
    account: Account,
    balance_minor: i64,
    debits_minor: i64,
    credits_minor: i64,
}

async fn list_accounts(State(state): State<AppState>) -> Json<Vec<AccountSummary>> {
    let store = state.store.read().await;
    let list = store
        .ledger
        .accounts
        .values()
        .cloned()
        .map(|account| {
            let totals = store
                .ledger
                .totals
                .get(&(account.id, account.currency))
                .copied()
                .unwrap_or_default();
            let balance_minor = store.ledger.balance(&account.id);
            AccountSummary {
                account,
                balance_minor,
                debits_minor: totals.debits,
                credits_minor: totals.credits,
            }
        })
        .collect();
    Json(list)
}

#[derive(Serialize)]
struct AccountDetailResponse {
    account: Account,
    balance_minor: i64,
    statement: Vec<paisa_ledger::AccountStatementEntry>,
}

async fn get_account_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<AccountDetailResponse>, ApiError> {
    let acc_id: AccountId = id.parse()?;
    let store = state.store.read().await;
    let account = store
        .ledger
        .accounts
        .get(&acc_id)
        .cloned()
        .ok_or(CoreError::AccountNotFound(acc_id))?;
    let balance_minor = store.ledger.balance(&acc_id);
    let statement = store.ledger.statement(&acc_id, None, None)?;
    Ok(Json(AccountDetailResponse {
        account,
        balance_minor,
        statement,
    }))
}

#[derive(Deserialize)]
struct BalanceQuery {
    as_of: Option<i64>,
    currency: Option<String>,
}

#[derive(Serialize)]
struct AccountBalanceResponse {
    account_id: AccountId,
    currency: Currency,
    balance_minor: i64,
    as_of_ts: Option<i64>,
}

async fn get_account_balance(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<BalanceQuery>,
) -> Result<Json<AccountBalanceResponse>, ApiError> {
    let acc_id: AccountId = id.parse()?;
    let store = state.store.read().await;
    let acc = store
        .ledger
        .accounts
        .get(&acc_id)
        .ok_or(CoreError::AccountNotFound(acc_id))?;
    let currency = match q.currency {
        Some(ref c) => c.parse()?,
        None => acc.currency,
    };
    let balance_minor = match q.as_of {
        Some(ts) => store.ledger.balance_at(&acc_id, currency, ts)?,
        None => store.ledger.balance_in(&acc_id, currency)?,
    };
    Ok(Json(AccountBalanceResponse {
        account_id: acc_id,
        currency,
        balance_minor,
        as_of_ts: q.as_of,
    }))
}

async fn get_journal_entry(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<JournalTransaction>, ApiError> {
    let jid: JournalId = id.parse()?;
    let store = state.store.read().await;
    store
        .ledger
        .journals
        .iter()
        .find(|j| j.id == jid)
        .cloned()
        .map(Json)
        .ok_or_else(|| ApiError::not_found(format!("journal {id} not found")))
}

async fn list_journals(State(state): State<AppState>) -> Json<Vec<JournalTransaction>> {
    let store = state.store.read().await;
    Json(
        store
            .ledger
            .journals
            .iter()
            .rev()
            .take(150)
            .cloned()
            .collect(),
    )
}

async fn get_ledger_integrity(State(state): State<AppState>) -> Json<serde_json::Value> {
    let store = state.store.read().await;
    let integrity = store.ledger.verify_integrity();
    let hash = store.ledger.state_hash();
    Json(serde_json::json!({
        "integrity": integrity,
        "state_hash": hash,
    }))
}

#[derive(Deserialize, Default)]
struct RunReplayRequest {
    #[serde(default)]
    source_label: Option<String>,
    #[serde(default)]
    from_ts: Option<i64>,
    #[serde(default)]
    to_ts: Option<i64>,
    #[serde(default)]
    jsonl_payload: Option<String>,
    #[serde(default)]
    checkpoint_index: Option<usize>,
}

async fn post_replay(
    State(state): State<AppState>,
    req: Option<Json<RunReplayRequest>>,
) -> Result<(StatusCode, Json<ReplayReport>), ApiError> {
    let params = req.map(|r| r.0).unwrap_or_default();
    let now_ts = Utc::now().timestamp();
    let replay_id = ReplayId::new();
    let engine = ReplayEngine::new(ReplayConfig::default());

    let mut store = state.store.write().await;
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

    store
        .replay_runs
        .push(serde_json::to_value(&report).map_err(|e| ApiError::internal(e.to_string()))?);
    state
        .metrics
        .replay_runs_total
        .fetch_add(1, Ordering::Relaxed);

    Ok((StatusCode::CREATED, Json(report)))
}

async fn list_replays(State(state): State<AppState>) -> Json<Vec<ReplayReport>> {
    let store = state.store.read().await;
    let list = store
        .replay_runs
        .iter()
        .filter_map(|v| serde_json::from_value::<ReplayReport>(v.clone()).ok())
        .collect();
    Json(list)
}

async fn get_replay(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ReplayReport>, ApiError> {
    let target: ReplayId = id.parse()?;
    let store = state.store.read().await;
    store
        .replay_runs
        .iter()
        .filter_map(|v| serde_json::from_value::<ReplayReport>(v.clone()).ok())
        .find(|r| r.replay_id == target)
        .map(Json)
        .ok_or_else(|| ApiError::not_found(format!("replay {id} not found")))
}

#[derive(Deserialize)]
struct ExceptionQuery {
    status: Option<String>,
}

async fn list_exceptions(
    State(state): State<AppState>,
    Query(q): Query<ExceptionQuery>,
) -> Json<Vec<ReconciliationException>> {
    let store = state.store.read().await;
    let status_filter = q.status.as_deref().map(|s| s.to_ascii_uppercase());
    let list = store
        .exceptions
        .iter()
        .filter_map(|v| serde_json::from_value::<ReconciliationException>(v.clone()).ok())
        .filter(|e| {
            status_filter.as_ref().is_none_or(|f| match f.as_str() {
                "OPEN" => e.status == ExceptionStatus::Open,
                "RESOLVED" => e.status == ExceptionStatus::Resolved,
                "IGNORED" => e.status == ExceptionStatus::Ignored,
                _ => true,
            })
        })
        .collect();
    Json(list)
}

#[derive(Deserialize)]
struct ResolveExceptionRequest {
    resolved_by: String,
    note: String,
    #[serde(default)]
    ignore: bool,
}

async fn resolve_exception(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<ResolveExceptionRequest>,
) -> Result<Json<ReconciliationException>, ApiError> {
    let exc_id: ExceptionId = id.parse()?;
    let now_ts = Utc::now().timestamp();
    let mut store = state.store.write().await;

    let mut typed: Vec<ReconciliationException> = store
        .exceptions
        .iter()
        .filter_map(|v| serde_json::from_value::<ReconciliationException>(v.clone()).ok())
        .collect();

    let updated = ReconciliationEngine::resolve_exception(
        &mut typed,
        exc_id,
        req.resolved_by,
        req.note,
        req.ignore,
        now_ts,
    )
    .map_err(|e| ApiError::bad_request(e.to_string()))?;

    store.exceptions = typed
        .into_iter()
        .filter_map(|e| serde_json::to_value(e).ok())
        .collect();

    state.metrics.reconciliation_exceptions_open.store(
        count_open_exceptions(&store.exceptions) as u64,
        Ordering::Relaxed,
    );

    Ok(Json(updated))
}

#[derive(Deserialize)]
struct SeedRequest {
    #[serde(default = "default_seed_count")]
    count: usize,
}
fn default_seed_count() -> usize {
    50
}

async fn post_demo_seed(
    State(state): State<AppState>,
    req: Option<Json<SeedRequest>>,
) -> Json<serde_json::Value> {
    let count = req.map(|r| r.count).unwrap_or(50).min(5_000);
    let mut store = state.store.write().await;
    *store = StorageEngine::new();
    seed_demo_data(&mut store, &state.metrics, count);
    Json(serde_json::json!({
        "seeded": true,
        "events": store.events.len(),
        "journals": store.ledger.journals.len(),
        "bank_lines": store.bank_lines.len(),
        "exceptions": store.exceptions.len(),
    }))
}

async fn get_openapi() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "openapi": "3.0.3",
        "info": {
            "title": "Paisa-rs Financial Reconciliation & Double-Entry Ledger API",
            "version": "0.1.0",
            "description": "Deterministic payment event ingestion, immutable double-entry ledger, three-way reconciliation, and shadow-ledger replay."
        },
        "paths": {
            "/v1/events": { "post": { "summary": "Ingest payment events" }, "get": { "summary": "List ingested events" } },
            "/v1/statements": { "post": { "summary": "Upload CSV/MT940/JSON bank statements" }, "get": { "summary": "List bank statement lines" } },
            "/v1/reconcile": { "post": { "summary": "Trigger three-way reconciliation" }, "get": { "summary": "List reconciliation runs" } },
            "/v1/reconcile/{id}": { "get": { "summary": "Get reconciliation report by ID" } },
            "/v1/ledger/accounts": { "get": { "summary": "List chart of accounts and balances" } },
            "/v1/ledger/accounts/{id}": { "get": { "summary": "Get account details and statement" } },
            "/v1/ledger/accounts/{id}/balance": { "get": { "summary": "Query current or historical account balance" } },
            "/v1/ledger/entries/{id}": { "get": { "summary": "Get immutable journal transaction by ID" } },
            "/v1/ledger/integrity": { "get": { "summary": "Verify double-entry ledger integrity and SHA-256 state hash" } },
            "/v1/replay": { "post": { "summary": "Run isolated shadow-ledger replay" }, "get": { "summary": "List replay runs" } },
            "/v1/replay/{id}": { "get": { "summary": "Get replay report by ID" } },
            "/v1/exceptions": { "get": { "summary": "List reconciliation exceptions" } },
            "/v1/exceptions/{id}/resolve": { "post": { "summary": "Resolve or ignore an exception with audit note" } },
            "/v1/metrics": { "get": { "summary": "Get JSON metrics snapshot" } },
            "/v1/metrics/prometheus": { "get": { "summary": "Get Prometheus text exposition metrics" } },
            "/v1/health": { "get": { "summary": "Service and ledger integrity health check" } }
        }
    }))
}

pub async fn serve_http(host: &str, port: u16, seed_count: Option<usize>) -> std::io::Result<()> {
    let state = AppState::new(seed_count);
    let app = build_router(state);
    let addr = format!("{host}:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(address = %addr, "Paisa-rs REST API listening");
    axum::serve(listener, app).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn api_serves_seeded_overview_reconcile_and_replay() {
        let state = AppState::new(Some(30));
        let app = build_router(state);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res_overview = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/overview")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res_overview.status(), StatusCode::OK);

        let res_recon = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/reconcile")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res_recon.status(), StatusCode::CREATED);
    }
}
