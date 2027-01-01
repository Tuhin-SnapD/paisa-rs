//! The tonic service. Every method is an adapter: proto in, one call into `paisa_service`, proto out.
//! No business logic lives here, which is the point of the extraction.

use crate::paisa::paisa_engine_server::PaisaEngine;
use crate::paisa::{
    AccountBalanceResponse, ExceptionResponse, GetAccountBalanceRequest, GetByIdRequest,
    HealthRequest, HealthResponse, IngestEventRequest, IngestEventResponse, IngestStatementRequest,
    IngestStatementResponse, ReconciliationReportResponse, ReplayReportResponse,
    ResolveExceptionRequest, RunReconciliationRequest, RunReplayRequest,
};
use paisa_service::{LedgerService, ReconcileParams, ReplayParams, ServiceError};
use paisa_storage::IngestOutcome;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct GrpcPaisa {
    pub service: LedgerService,
}

impl GrpcPaisa {
    pub fn new(service: LedgerService) -> Self {
        Self { service }
    }
}

fn status(err: ServiceError) -> Status {
    match err {
        ServiceError::NotFound(m) => Status::not_found(m),
        ServiceError::BadRequest(m) => Status::invalid_argument(m),
        ServiceError::Conflict(m) => Status::already_exists(m),
        ServiceError::Internal(m) => Status::internal(m),
        ServiceError::Core(e) => Status::invalid_argument(e.to_string()),
    }
}

#[tonic::async_trait]
impl PaisaEngine for GrpcPaisa {
    async fn ingest_event(
        &self,
        request: Request<IngestEventRequest>,
    ) -> Result<Response<IngestEventResponse>, Status> {
        let req = request.into_inner();
        let raw: paisa_ingestion::RawPaymentPayload = serde_json::from_value(serde_json::json!({
            "idempotency_key": req.idempotency_key,
            "source_system": req.source_system,
            "payment_ref": req.payment_ref,
            "merchant_id": req.merchant_id,
            "amount_minor": req.amount_minor,
            "currency": req.currency,
            "status": req.status,
            "event_type": req.event_type,
            "event_timestamp": req.event_timestamp,
            "schema_version": req.schema_version,
        }))
        .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let now_ts = chrono::Utc::now().timestamp();
        let summary = self
            .service
            .ingest_events(vec![raw], now_ts)
            .await
            .map_err(status)?;

        let (outcome, event_id, journal_id) = match summary.outcomes.first() {
            Some(IngestOutcome::Posted {
                event_id,
                journal_id,
            }) => ("POSTED", event_id.to_string(), journal_id.to_string()),
            Some(IngestOutcome::Duplicate {
                original_event_id,
                original_journal_id,
                ..
            }) => (
                "DUPLICATE",
                original_event_id.to_string(),
                original_journal_id.to_string(),
            ),
            None => ("NONE", String::new(), String::new()),
        };
        Ok(Response::new(IngestEventResponse {
            outcome: outcome.to_string(),
            event_id,
            journal_id,
        }))
    }

    async fn ingest_statement(
        &self,
        request: Request<IngestStatementRequest>,
    ) -> Result<Response<IngestStatementResponse>, Status> {
        let req = request.into_inner();
        let (_parsed, added) = self
            .service
            .ingest_statement(&req.format, &req.payload, &req.source)
            .await
            .map_err(status)?;
        Ok(Response::new(IngestStatementResponse {
            lines_added: added as u32,
        }))
    }

    async fn run_reconciliation(
        &self,
        request: Request<RunReconciliationRequest>,
    ) -> Result<Response<ReconciliationReportResponse>, Status> {
        let req = request.into_inner();
        let params = ReconcileParams {
            timestamp_tolerance_secs: (req.timestamp_tolerance_secs != 0)
                .then_some(req.timestamp_tolerance_secs),
            fee_tolerance_minor: (req.fee_tolerance_minor != 0).then_some(req.fee_tolerance_minor),
            max_fuzzy_distance: (req.max_fuzzy_distance != 0)
                .then_some(req.max_fuzzy_distance as usize),
        };
        let report = self
            .service
            .run_reconciliation(params, chrono::Utc::now().timestamp())
            .await
            .map_err(status)?;
        Ok(Response::new(ReconciliationReportResponse {
            run_id: report.run_id.to_string(),
            rule_version: report.rule_version,
            total_gateway_events: report.total_gateway_events as u32,
            matched_count: report.matched_count as u32,
            exception_count: report.exception_count as u32,
        }))
    }

    async fn get_reconciliation(
        &self,
        request: Request<GetByIdRequest>,
    ) -> Result<Response<ReconciliationReportResponse>, Status> {
        let id = request.into_inner().id;
        let report = self.service.get_reconciliation(&id).await.map_err(status)?;
        Ok(Response::new(ReconciliationReportResponse {
            run_id: report.run_id.to_string(),
            rule_version: report.rule_version,
            total_gateway_events: report.total_gateway_events as u32,
            matched_count: report.matched_count as u32,
            exception_count: report.exception_count as u32,
        }))
    }

    async fn get_account_balance(
        &self,
        request: Request<GetAccountBalanceRequest>,
    ) -> Result<Response<AccountBalanceResponse>, Status> {
        let req = request.into_inner();
        let out = self
            .service
            .account_balance(
                &req.account_id,
                (!req.currency.is_empty()).then_some(req.currency.as_str()),
                (req.as_of_ts != 0).then_some(req.as_of_ts),
            )
            .await
            .map_err(status)?;
        Ok(Response::new(AccountBalanceResponse {
            account_id: out.account_id.to_string(),
            currency: out.currency.code().to_string(),
            balance_minor: out.balance_minor,
        }))
    }

    async fn run_replay(
        &self,
        request: Request<RunReplayRequest>,
    ) -> Result<Response<ReplayReportResponse>, Status> {
        let req = request.into_inner();
        let params = ReplayParams {
            source_label: None,
            from_ts: (req.from_ts != 0).then_some(req.from_ts),
            to_ts: (req.to_ts != 0).then_some(req.to_ts),
            jsonl_payload: None,
            checkpoint_index: None,
        };
        let report = self
            .service
            .run_replay(params, chrono::Utc::now().timestamp())
            .await
            .map_err(status)?;
        Ok(Response::new(ReplayReportResponse {
            replay_id: report.replay_id.to_string(),
            deterministic: report.deterministic,
            original_state_hash: report.original_state_hash.hex.clone(),
            replayed_state_hash: report.replayed_state_hash.hex.clone(),
        }))
    }

    async fn resolve_exception(
        &self,
        request: Request<ResolveExceptionRequest>,
    ) -> Result<Response<ExceptionResponse>, Status> {
        let req = request.into_inner();
        let updated = self
            .service
            .resolve_exception(
                &req.exception_id,
                req.resolved_by,
                req.note,
                req.ignore,
                chrono::Utc::now().timestamp(),
            )
            .await
            .map_err(status)?;
        Ok(Response::new(ExceptionResponse {
            exception_id: updated.id.to_string(),
            status: format!("{:?}", updated.status).to_uppercase(),
        }))
    }

    async fn health(
        &self,
        _request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        let health = self.service.health().await;
        Ok(Response::new(HealthResponse {
            status: health.status,
            ledger_integrity_valid: health.ledger_integrity_valid,
        }))
    }
}
