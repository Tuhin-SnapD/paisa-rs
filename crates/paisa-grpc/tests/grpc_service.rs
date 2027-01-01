//! Drives the gRPC service over a real TCP connection with the generated client.
//!
//! The service is the same `LedgerService` the REST API uses, so these tests are checking the
//! transport adapter, not a second implementation.

use paisa_grpc::paisa::paisa_engine_client::PaisaEngineClient;
use paisa_grpc::paisa::paisa_engine_server::PaisaEngineServer;
use paisa_grpc::paisa::{
    GetAccountBalanceRequest, HealthRequest, IngestEventRequest, RunReconciliationRequest,
    RunReplayRequest,
};
use paisa_grpc::GrpcPaisa;
use paisa_observability::MetricsRegistry;
use paisa_service::LedgerService;
use paisa_storage::StorageEngine;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

async fn serve() -> String {
    let store = StorageEngine::new();
    let service = LedgerService::new(store, Arc::new(MetricsRegistry::new()));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let grpc = GrpcPaisa::new(service);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(PaisaEngineServer::new(grpc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("serve");
    });
    format!("http://{addr}")
}

fn event(key: &str) -> IngestEventRequest {
    IngestEventRequest {
        idempotency_key: key.to_string(),
        source_system: "grpc-test".to_string(),
        payment_ref: format!("pay-{key}"),
        merchant_id: "m-1".to_string(),
        amount_minor: 12_500,
        currency: "USD".to_string(),
        status: "CAPTURED".to_string(),
        event_type: "PAYMENT_CAPTURED".to_string(),
        event_timestamp: 1_764_900_000,
        schema_version: 1,
    }
}

#[tokio::test]
async fn health_over_grpc_reports_the_ledger_state() {
    let url = serve().await;
    let mut client = PaisaEngineClient::connect(url).await.expect("connect");
    let health = client
        .health(HealthRequest {})
        .await
        .expect("health")
        .into_inner();
    assert_eq!(health.status, "HEALTHY");
    assert!(health.ledger_integrity_valid);
}

#[tokio::test]
async fn ingest_over_grpc_posts_once_and_reports_the_duplicate() {
    let url = serve().await;
    let mut client = PaisaEngineClient::connect(url).await.expect("connect");

    let first = client
        .ingest_event(event("k-1"))
        .await
        .expect("ingest")
        .into_inner();
    assert_eq!(first.outcome, "POSTED");
    assert!(!first.event_id.is_empty(), "event id comes back");
    assert!(!first.journal_id.is_empty(), "journal id comes back");

    let second = client
        .ingest_event(event("k-1"))
        .await
        .expect("re-ingest")
        .into_inner();
    assert_eq!(second.outcome, "DUPLICATE");
    assert_eq!(
        second.event_id, first.event_id,
        "the duplicate points at the original"
    );
}

#[tokio::test]
async fn balance_after_ingest_is_readable_over_grpc() {
    let url = serve().await;
    let mut client = PaisaEngineClient::connect(url).await.expect("connect");
    client.ingest_event(event("k-2")).await.expect("ingest");

    // The standard chart's gateway clearing account for USD, at its deterministic id.
    let account = paisa_core::AccountId::deterministic("acc:gateway_clearing:USD");
    let balance = client
        .get_account_balance(GetAccountBalanceRequest {
            account_id: account.to_string(),
            currency: "USD".to_string(),
            as_of_ts: 0,
        })
        .await
        .expect("balance")
        .into_inner();
    assert_eq!(balance.currency, "USD");
    assert!(
        balance.balance_minor > 0,
        "clearing account holds the captured amount"
    );
}

#[tokio::test]
async fn reconciliation_and_replay_run_over_grpc() {
    let url = serve().await;
    let mut client = PaisaEngineClient::connect(url).await.expect("connect");
    for key in ["k-3", "k-4"] {
        client.ingest_event(event(key)).await.expect("ingest");
    }

    let report = client
        .run_reconciliation(RunReconciliationRequest::default())
        .await
        .expect("reconcile")
        .into_inner();
    assert!(!report.run_id.is_empty());

    let replay = client
        .run_replay(RunReplayRequest {
            scope_type: "FULL".to_string(),
            from_ts: 0,
            to_ts: 0,
            verify_determinism: true,
        })
        .await
        .expect("replay")
        .into_inner();
    assert!(!replay.replay_id.is_empty());
    assert!(replay.deterministic, "replay is deterministic");
    assert_eq!(replay.original_state_hash, replay.replayed_state_hash);
}

#[tokio::test]
async fn a_bad_account_id_is_an_invalid_argument_not_a_panic() {
    let url = serve().await;
    let mut client = PaisaEngineClient::connect(url).await.expect("connect");
    let err = client
        .get_account_balance(GetAccountBalanceRequest {
            account_id: "not-a-uuid".to_string(),
            currency: String::new(),
            as_of_ts: 0,
        })
        .await
        .expect_err("must fail");
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}
