use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tracing_subscriber::{fmt, EnvFilter};

pub mod otlp;

pub fn init_tracing(json_logs: bool) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,tower_http=info,paisa=debug"));
    if json_logs {
        let _ = fmt()
            .with_env_filter(filter)
            .json()
            .with_current_span(true)
            .try_init();
    } else {
        let _ = fmt().with_env_filter(filter).try_init();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub events_ingested_total: u64,
    pub events_duplicated_total: u64,
    pub events_dlq_total: u64,
    pub journals_posted_total: u64,
    pub reconciliation_runs_total: u64,
    pub reconciliation_exceptions_open: u64,
    pub replay_runs_total: u64,
    pub http_requests_total: u64,
    pub http_errors_total: u64,
    pub avg_request_latency_ms: f64,
    pub uptime_secs: u64,
}

#[derive(Debug)]
pub struct MetricsRegistry {
    pub started_at: Instant,
    pub events_ingested_total: AtomicU64,
    pub events_duplicated_total: AtomicU64,
    pub events_dlq_total: AtomicU64,
    pub journals_posted_total: AtomicU64,
    pub reconciliation_runs_total: AtomicU64,
    pub reconciliation_exceptions_open: AtomicU64,
    pub replay_runs_total: AtomicU64,
    pub http_requests_total: AtomicU64,
    pub http_errors_total: AtomicU64,
    pub total_request_latency_us: AtomicU64,
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            events_ingested_total: AtomicU64::new(0),
            events_duplicated_total: AtomicU64::new(0),
            events_dlq_total: AtomicU64::new(0),
            journals_posted_total: AtomicU64::new(0),
            reconciliation_runs_total: AtomicU64::new(0),
            reconciliation_exceptions_open: AtomicU64::new(0),
            replay_runs_total: AtomicU64::new(0),
            http_requests_total: AtomicU64::new(0),
            http_errors_total: AtomicU64::new(0),
            total_request_latency_us: AtomicU64::new(0),
        }
    }

    pub fn record_http_request(&self, latency_us: u64, is_error: bool) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
        self.total_request_latency_us
            .fetch_add(latency_us, Ordering::Relaxed);
        if is_error {
            self.http_errors_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let reqs = self.http_requests_total.load(Ordering::Relaxed);
        let lat_us = self.total_request_latency_us.load(Ordering::Relaxed);
        let avg_ms = if reqs > 0 {
            (lat_us as f64 / reqs as f64) / 1000.0
        } else {
            0.0
        };
        MetricsSnapshot {
            events_ingested_total: self.events_ingested_total.load(Ordering::Relaxed),
            events_duplicated_total: self.events_duplicated_total.load(Ordering::Relaxed),
            events_dlq_total: self.events_dlq_total.load(Ordering::Relaxed),
            journals_posted_total: self.journals_posted_total.load(Ordering::Relaxed),
            reconciliation_runs_total: self.reconciliation_runs_total.load(Ordering::Relaxed),
            reconciliation_exceptions_open: self
                .reconciliation_exceptions_open
                .load(Ordering::Relaxed),
            replay_runs_total: self.replay_runs_total.load(Ordering::Relaxed),
            http_requests_total: reqs,
            http_errors_total: self.http_errors_total.load(Ordering::Relaxed),
            avg_request_latency_ms: (avg_ms * 1000.0).round() / 1000.0,
            uptime_secs: self.started_at.elapsed().as_secs(),
        }
    }

    pub fn render_prometheus(&self) -> String {
        let s = self.snapshot();
        format!(
            "# HELP paisa_events_ingested_total Total payment events accepted\n\
             # TYPE paisa_events_ingested_total counter\n\
             paisa_events_ingested_total {}\n\
             # HELP paisa_events_duplicated_total Total duplicate payment events intercepted\n\
             # TYPE paisa_events_duplicated_total counter\n\
             paisa_events_duplicated_total {}\n\
             # HELP paisa_events_dlq_total Total malformed events routed to DLQ\n\
             # TYPE paisa_events_dlq_total counter\n\
             paisa_events_dlq_total {}\n\
             # HELP paisa_journals_posted_total Total immutable double-entry journals posted\n\
             # TYPE paisa_journals_posted_total counter\n\
             paisa_journals_posted_total {}\n\
             # HELP paisa_reconciliation_runs_total Total three-way reconciliation runs executed\n\
             # TYPE paisa_reconciliation_runs_total counter\n\
             paisa_reconciliation_runs_total {}\n\
             # HELP paisa_reconciliation_exceptions_open Currently open reconciliation exceptions\n\
             # TYPE paisa_reconciliation_exceptions_open gauge\n\
             paisa_reconciliation_exceptions_open {}\n\
             # HELP paisa_replay_runs_total Total deterministic shadow-ledger replays\n\
             # TYPE paisa_replay_runs_total counter\n\
             paisa_replay_runs_total {}\n\
             # HELP paisa_http_requests_total Total HTTP requests served\n\
             # TYPE paisa_http_requests_total counter\n\
             paisa_http_requests_total {}\n\
             # HELP paisa_http_errors_total Total HTTP 4xx/5xx responses\n\
             # TYPE paisa_http_errors_total counter\n\
             paisa_http_errors_total {}\n\
             # HELP paisa_uptime_seconds Process uptime in seconds\n\
             # TYPE paisa_uptime_seconds gauge\n\
             paisa_uptime_seconds {}\n",
            s.events_ingested_total,
            s.events_duplicated_total,
            s.events_dlq_total,
            s.journals_posted_total,
            s.reconciliation_runs_total,
            s.reconciliation_exceptions_open,
            s.replay_runs_total,
            s.http_requests_total,
            s.http_errors_total,
            s.uptime_secs
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentHealth {
    pub name: String,
    pub status: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthReport {
    pub status: String,
    pub service: String,
    pub version: String,
    pub ledger_integrity_valid: bool,
    pub uptime_secs: u64,
    pub components: Vec<ComponentHealth>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_prometheus_metrics() {
        let reg = MetricsRegistry::new();
        reg.events_ingested_total.fetch_add(42, Ordering::Relaxed);
        reg.record_http_request(2500, false);
        let prom = reg.render_prometheus();
        assert!(prom.contains("paisa_events_ingested_total 42"));
        assert!(prom.contains("paisa_http_requests_total 1"));
    }
}
