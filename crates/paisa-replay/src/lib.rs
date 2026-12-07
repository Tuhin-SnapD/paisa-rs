use paisa_core::*;
use paisa_ingestion::{event_to_journal, IngestionPipeline, RetryPolicy};
use paisa_ledger::{IntegrityReport, Ledger, StandardAccounts};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReplayScope {
    Full,
    DateRange { from_ts: i64, to_ts: i64 },
    OffsetRange { start: usize, end: usize },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplayCheckpoint {
    pub processed_events: usize,
    pub last_event_id: Option<EventId>,
    pub shadow_hash: StateHash,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BalanceDiff {
    pub account_id: AccountId,
    pub currency: Currency,
    pub original_balance: i64,
    pub replayed_balance: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayReport {
    pub replay_id: ReplayId,
    pub source_label: String,
    pub scope: ReplayScope,
    pub engine_version: String,
    pub rule_version: String,
    pub total_events: usize,
    pub successful_events: usize,
    pub duplicate_events: usize,
    pub failed_events: usize,
    pub journals_generated: usize,
    pub invariant_report: IntegrityReport,
    pub original_state_hash: StateHash,
    pub replayed_state_hash: StateHash,
    pub deterministic: bool,
    pub diffs: Vec<BalanceDiff>,
    pub checkpoints: Vec<ReplayCheckpoint>,
    pub duration_ms: u128,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct ReplayConfig {
    pub engine_version: String,
    pub rule_version: String,
    pub checkpoint_interval: usize,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            engine_version: env!("CARGO_PKG_VERSION").to_string(),
            rule_version: "recon-v1.2.0".to_string(),
            checkpoint_interval: 50,
        }
    }
}

pub struct ReplayEngine {
    pub config: ReplayConfig,
}

impl Default for ReplayEngine {
    fn default() -> Self {
        Self::new(ReplayConfig::default())
    }
}

impl ReplayEngine {
    pub fn new(config: ReplayConfig) -> Self {
        Self { config }
    }

    /// Deterministically replays normalized events into a fresh, isolated shadow ledger
    /// and compares the resulting state hash and account balances against an optional reference ledger.
    pub fn replay_events(
        &self,
        replay_id: ReplayId,
        source_label: impl Into<String>,
        scope: ReplayScope,
        events: &[PaymentEvent],
        reference_ledger: Option<&Ledger>,
        created_at: i64,
    ) -> ReplayReport {
        let start = Instant::now();
        let mut shadow = create_shadow_ledger();

        let filtered = filter_and_sort_events(events, &scope);
        let mut seen_keys = BTreeSet::new();
        let mut successful = 0usize;
        let mut duplicates = 0usize;
        let mut failed = 0usize;
        let mut checkpoints = Vec::new();
        let interval = self.config.checkpoint_interval.max(1);

        for (idx, ev) in filtered.iter().enumerate() {
            if let Err(_) = ev.validate() {
                failed += 1;
                continue;
            }
            if !seen_keys.insert(ev.idempotency_key.clone()) {
                duplicates += 1;
                continue;
            }
            match event_to_journal(ev) {
                Ok(tx) => match shadow.post(tx) {
                    Ok(()) => successful += 1,
                    Err(CoreError::DuplicateIdempotency) => duplicates += 1,
                    Err(_) => failed += 1,
                },
                Err(_) => failed += 1,
            }

            if (idx + 1) % interval == 0 {
                checkpoints.push(ReplayCheckpoint {
                    processed_events: idx + 1,
                    last_event_id: Some(ev.event_id),
                    shadow_hash: shadow.state_hash(),
                    timestamp: created_at,
                });
            }
        }

        let replayed_state_hash = shadow.state_hash();
        let original_state_hash = reference_ledger
            .map(|l| l.state_hash())
            .unwrap_or_else(|| replayed_state_hash.clone());

        let diffs = reference_ledger
            .map(|orig| compute_balance_diffs(orig, &shadow))
            .unwrap_or_default();

        let deterministic =
            replayed_state_hash.hex == original_state_hash.hex && diffs.is_empty();
        let invariant_report = shadow.verify_integrity();

        ReplayReport {
            replay_id,
            source_label: source_label.into(),
            scope,
            engine_version: self.config.engine_version.clone(),
            rule_version: self.config.rule_version.clone(),
            total_events: filtered.len(),
            successful_events: successful,
            duplicate_events: duplicates,
            failed_events: failed,
            journals_generated: shadow.journals.len(),
            invariant_report,
            original_state_hash,
            replayed_state_hash,
            deterministic,
            diffs,
            checkpoints,
            duration_ms: start.elapsed().as_millis(),
            created_at,
        }
    }

    /// Replays raw JSONL content (including duplicates & malformed lines) in an isolated shadow ledger.
    pub fn replay_jsonl(
        &self,
        replay_id: ReplayId,
        source_label: impl Into<String>,
        scope: ReplayScope,
        jsonl: &str,
        reference_ledger: Option<&Ledger>,
        created_at: i64,
    ) -> ReplayReport {
        let start = Instant::now();
        let mut pipe = IngestionPipeline::new(RetryPolicy::default());
        let batch = pipe.ingest_jsonl(jsonl, created_at);

        let mut report = self.replay_events(
            replay_id,
            source_label,
            scope,
            &batch.accepted,
            reference_ledger,
            created_at,
        );
        report.duplicate_events += batch.duplicates.len();
        report.failed_events += batch.dead_letters.len();
        report.total_events += batch.duplicates.len() + batch.dead_letters.len();
        report.duration_ms = start.elapsed().as_millis();
        report
    }

    /// Simulates interrupted replay recovery from a checkpoint index by continuing into a shadow ledger.
    pub fn replay_from_checkpoint(
        &self,
        replay_id: ReplayId,
        source_label: impl Into<String>,
        events: &[PaymentEvent],
        checkpoint_processed: usize,
        reference_ledger: Option<&Ledger>,
        created_at: i64,
    ) -> ReplayReport {
        let sorted = filter_and_sort_events(events, &ReplayScope::Full);
        let mut shadow = create_shadow_ledger();
        let mut seen = BTreeSet::new();

        // Phase A: reconstruct pre-checkpoint state
        for ev in sorted.iter().take(checkpoint_processed) {
            if ev.validate().is_ok() && seen.insert(ev.idempotency_key.clone()) {
                if let Ok(tx) = event_to_journal(ev) {
                    let _ = shadow.post(tx);
                }
            }
        }
        let cp = ReplayCheckpoint {
            processed_events: checkpoint_processed.min(sorted.len()),
            last_event_id: sorted
                .get(checkpoint_processed.saturating_sub(1))
                .map(|e| e.event_id),
            shadow_hash: shadow.state_hash(),
            timestamp: created_at,
        };

        // Phase B: resume remaining events
        let mut successful = cp.processed_events;
        let mut duplicates = 0usize;
        let mut failed = 0usize;
        for ev in sorted.iter().skip(checkpoint_processed) {
            if ev.validate().is_err() {
                failed += 1;
                continue;
            }
            if !seen.insert(ev.idempotency_key.clone()) {
                duplicates += 1;
                continue;
            }
            match event_to_journal(ev).and_then(|tx| shadow.post(tx)) {
                Ok(()) => successful += 1,
                Err(CoreError::DuplicateIdempotency) => duplicates += 1,
                Err(_) => failed += 1,
            }
        }

        let replayed_state_hash = shadow.state_hash();
        let original_state_hash = reference_ledger
            .map(|l| l.state_hash())
            .unwrap_or_else(|| replayed_state_hash.clone());
        let diffs = reference_ledger
            .map(|orig| compute_balance_diffs(orig, &shadow))
            .unwrap_or_default();

        ReplayReport {
            replay_id,
            source_label: source_label.into(),
            scope: ReplayScope::Full,
            engine_version: self.config.engine_version.clone(),
            rule_version: self.config.rule_version.clone(),
            total_events: sorted.len(),
            successful_events: successful,
            duplicate_events: duplicates,
            failed_events: failed,
            journals_generated: shadow.journals.len(),
            invariant_report: shadow.verify_integrity(),
            deterministic: replayed_state_hash.hex == original_state_hash.hex && diffs.is_empty(),
            original_state_hash,
            replayed_state_hash,
            diffs,
            checkpoints: vec![cp],
            duration_ms: 0,
            created_at,
        }
    }
}

fn create_shadow_ledger() -> Ledger {
    let mut shadow = Ledger::new();
    for c in [Currency::USD, Currency::INR, Currency::EUR, Currency::GBP] {
        StandardAccounts::deterministic(c).install(&mut shadow, c, 1_764_800_000);
    }
    shadow
}

fn filter_and_sort_events(events: &[PaymentEvent], scope: &ReplayScope) -> Vec<PaymentEvent> {
    let mut list: Vec<PaymentEvent> = match scope {
        ReplayScope::Full => events.to_vec(),
        ReplayScope::DateRange { from_ts, to_ts } => events
            .iter()
            .filter(|e| e.event_timestamp >= *from_ts && e.event_timestamp <= *to_ts)
            .cloned()
            .collect(),
        ReplayScope::OffsetRange { start, end } => events
            .iter()
            .skip(*start)
            .take(end.saturating_sub(*start))
            .cloned()
            .collect(),
    };

    // Stable deterministic ordering independent of arrival/network jitter
    list.sort_by(|a, b| {
        a.event_timestamp
            .cmp(&b.event_timestamp)
            .then_with(|| a.received_timestamp.cmp(&b.received_timestamp))
            .then_with(|| a.event_id.cmp(&b.event_id))
    });
    list
}

fn compute_balance_diffs(original: &Ledger, replayed: &Ledger) -> Vec<BalanceDiff> {
    let mut all_keys = BTreeSet::new();
    for k in original.totals.keys() {
        all_keys.insert(*k);
    }
    for k in replayed.totals.keys() {
        all_keys.insert(*k);
    }

    let mut diffs = Vec::new();
    for (account_id, currency) in all_keys {
        let orig_bal = original.balance_in(&account_id, currency).unwrap_or(0);
        let rep_bal = replayed.balance_in(&account_id, currency).unwrap_or(0);
        if orig_bal != rep_bal {
            diffs.push(BalanceDiff {
                account_id,
                currency,
                original_balance: orig_bal,
                replayed_balance: rep_bal,
            });
        }
    }
    diffs
}

#[cfg(test)]
mod tests {
    use super::*;
    use paisa_ingestion::SyntheticWorkloadGenerator;

    #[test]
    fn replay_produces_identical_state_hash_even_when_input_shuffled() {
        let ds = SyntheticWorkloadGenerator::generate(30, 1_764_900_000);
        let engine = ReplayEngine::default();

        let report_a = engine.replay_events(
            ReplayId::deterministic("rep-a"),
            "synthetic-day-1",
            ReplayScope::Full,
            &ds.events,
            None,
            1_764_905_000,
        );

        let mut reversed_events = ds.events.clone();
        reversed_events.reverse();
        let report_b = engine.replay_events(
            ReplayId::deterministic("rep-b"),
            "synthetic-day-1-reversed",
            ReplayScope::Full,
            &reversed_events,
            None,
            1_764_905_000,
        );

        assert_eq!(report_a.replayed_state_hash.hex, report_b.replayed_state_hash.hex);
        assert!(report_a.invariant_report.valid);
        assert!(report_b.invariant_report.valid);

        let resumed = engine.replay_from_checkpoint(
            ReplayId::deterministic("rep-resume"),
            "resumed",
            &reversed_events,
            10,
            None,
            1_764_905_000,
        );
        assert_eq!(resumed.replayed_state_hash.hex, report_a.replayed_state_hash.hex);
    }
}
