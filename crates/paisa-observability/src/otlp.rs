//! OpenTelemetry export over OTLP/gRPC.
//!
//! Spans go to a collector at `endpoint`. Nothing here is required for the engine to run: with no
//! endpoint configured the process keeps its counters and its tracing subscriber and exports
//! nothing, which is what every test that does not start a collector relies on.

use opentelemetry::trace::{Span, Tracer, TracerProvider as _};
use opentelemetry::KeyValue;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::trace::TracerProvider;
use opentelemetry_sdk::Resource;
use std::time::Duration;

/// Keeps the provider alive for as long as the process needs it, and flushes on drop so a short
/// lived run still delivers its spans.
pub struct OtlpGuard {
    provider: TracerProvider,
}

impl Drop for OtlpGuard {
    fn drop(&mut self) {
        let _ = self.provider.shutdown();
    }
}

/// Exports spans to an OTLP/gRPC endpoint such as `http://127.0.0.1:4317`.
pub fn init_otlp(endpoint: &str, service_name: &str) -> Result<OtlpGuard, String> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .with_timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| format!("build OTLP span exporter: {e}"))?;

    let provider = TracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .with_resource(resource(service_name))
        .build();

    opentelemetry::global::set_tracer_provider(provider.clone());
    Ok(OtlpGuard { provider })
}

fn resource(service_name: &str) -> Resource {
    Resource::new(vec![KeyValue::new(
        "service.name",
        service_name.to_string(),
    )])
}

/// Exports spans immediately on span end instead of batching. Used by tests, where a 5 s batch
/// delay would mean asserting on a file that is still empty.
pub fn init_otlp_immediate(endpoint: &str, service_name: &str) -> Result<OtlpGuard, String> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .with_timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| format!("build OTLP span exporter: {e}"))?;
    let provider = TracerProvider::builder()
        .with_simple_exporter(exporter)
        .with_resource(resource(service_name))
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    Ok(OtlpGuard { provider })
}

/// Starts a span on the global tracer. Dropping it ends the span.
pub fn start_span(name: &'static str) -> opentelemetry::global::BoxedSpan {
    opentelemetry::global::tracer("paisa").start(name)
}

/// Records an attribute on a span, for example the outcome of the operation.
pub fn record(span: &mut opentelemetry::global::BoxedSpan, key: &str, value: impl Into<String>) {
    span.set_attribute(KeyValue::new(key.to_string(), value.into()));
}

/// The endpoint the process should export to, if any.
pub fn endpoint_from_env() -> Option<String> {
    std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty())
}
