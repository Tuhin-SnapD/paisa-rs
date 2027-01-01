//! Proves the service really exports spans, by running a real OpenTelemetry collector and reading
//! what it wrote.
//!
//! The collector is a user-space binary (otelcol-contrib) started here with a config whose only
//! exporter is `file`, so the assertion is on the span that actually crossed the wire, not on a
//! mock exporter's in-process buffer. If the binary is missing the test fails and says so.
//!
//! CI runs it against the pinned collector the integration job downloads. Locally, put the binary at
//! `/tmp/otelcol/otelcol-contrib` with `/tmp/otelcol/config.yaml` beside it, then:
//!
//! ```text
//! cargo test -p paisa-service --test otel_export
//! ```

use paisa_observability::otlp;
use paisa_observability::MetricsRegistry;
use paisa_service::LedgerService;
use paisa_storage::StorageEngine;
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

const COLLECTOR: &str = "/tmp/otelcol/otelcol-contrib";
const CONFIG: &str = "/tmp/otelcol/config.yaml";
const OUT: &str = "/tmp/otel-out.json";

fn start_collector() -> Child {
    assert!(
        std::path::Path::new(COLLECTOR).exists(),
        "collector binary missing at {COLLECTOR}; download otelcol-contrib to run this test"
    );
    let _ = std::fs::remove_file(OUT);
    Command::new(COLLECTOR)
        .arg(format!("--config={CONFIG}"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("start the collector")
}

fn wait_for_port(addr: &str, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if std::net::TcpStream::connect(addr).is_ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    false
}

fn read_export() -> String {
    std::fs::read_to_string(OUT).unwrap_or_default()
}

fn event(key: &str) -> paisa_ingestion::RawPaymentPayload {
    serde_json::from_value(serde_json::json!({
        "idempotency_key": key,
        "source_system": "otel-test",
        "payment_ref": format!("pay-{key}"),
        "merchant_id": "m-1",
        "amount_minor": 9_900,
        "currency": "USD",
        "status": "CAPTURED",
        "event_type": "PAYMENT_CAPTURED",
        "event_timestamp": 1_764_900_000,
    }))
    .expect("valid payload")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs otelcol-contrib at /tmp/otelcol/otelcol-contrib; run with --ignored"]
async fn service_spans_reach_a_real_collector() {
    let mut collector = start_collector();
    assert!(
        wait_for_port("127.0.0.1:4317", Duration::from_secs(20)),
        "collector did not open 127.0.0.1:4317"
    );

    {
        let guard = otlp::init_otlp_immediate("http://127.0.0.1:4317", "paisa-test")
            .expect("init OTLP export");

        let service = LedgerService::new(StorageEngine::new(), Arc::new(MetricsRegistry::new()));
        let summary = service
            .ingest_events(vec![event("otel-1")], 1_764_900_100)
            .await
            .unwrap();
        assert_eq!(summary.accepted, 1);
        service
            .run_replay(Default::default(), 1_764_900_200)
            .await
            .unwrap();

        drop(guard); // flushes the exporter
    }

    // The file exporter appends as spans arrive; give it a moment.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut seen = String::new();
    while Instant::now() < deadline {
        seen = read_export();
        if seen.contains("paisa.ingest_events") && seen.contains("paisa.run_replay") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let _ = collector.kill();
    let _ = collector.wait();

    assert!(
        seen.contains("paisa.ingest_events"),
        "the ingest span never reached the collector; file held: {}",
        &seen[..seen.len().min(400)]
    );
    assert!(
        seen.contains("paisa.run_replay"),
        "the replay span never reached the collector; file held: {}",
        &seen[..seen.len().min(400)]
    );
    assert!(
        seen.contains("paisa-test"),
        "the service name travels with the span"
    );
}
