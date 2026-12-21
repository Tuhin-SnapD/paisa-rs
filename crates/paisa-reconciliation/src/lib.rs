use paisa_core::*;
use paisa_ledger::Ledger;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationConfig {
    pub rule_version: String,
    pub timestamp_tolerance_secs: i64,
    pub fee_tolerance_minor: i64,
    pub max_fuzzy_distance: usize,
}

impl Default for ReconciliationConfig {
    fn default() -> Self {
        Self {
            rule_version: "recon-v1.2.0".to_string(),
            timestamp_tolerance_secs: 86_400, // 24 hours
            fee_tolerance_minor: 50,          // 0.50 major unit
            max_fuzzy_distance: 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExceptionStatus {
    Open,
    Resolved,
    Ignored,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationDecision {
    pub payment_ref: String,
    pub category: DiscrepancyCategory,
    pub strategy: String,
    pub confidence_score: f64,
    pub tolerance_used: String,
    pub rule_version: String,
    pub matched_gateway_event_id: Option<EventId>,
    pub matched_bank_line_ids: Vec<StatementLineId>,
    pub matched_journal_ids: Vec<JournalId>,
    pub gateway_amount_minor: Option<i64>,
    pub bank_amount_minor: Option<i64>,
    pub ledger_amount_minor: Option<i64>,
    pub currency: Currency,
    pub evidence: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationException {
    pub id: ExceptionId,
    pub run_id: ReconciliationId,
    pub payment_ref: String,
    pub category: DiscrepancyCategory,
    pub status: ExceptionStatus,
    pub gateway_amount_minor: Option<i64>,
    pub bank_amount_minor: Option<i64>,
    pub ledger_amount_minor: Option<i64>,
    pub currency: Currency,
    pub strategy: String,
    pub confidence_score: f64,
    pub evidence: Vec<String>,
    pub resolution_note: Option<String>,
    pub resolved_by: Option<String>,
    pub resolved_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationReport {
    pub run_id: ReconciliationId,
    pub rule_version: String,
    pub created_at: i64,
    pub total_gateway_events: usize,
    pub total_bank_lines: usize,
    pub total_ledger_journals: usize,
    pub matched_count: usize,
    pub exception_count: usize,
    pub category_counts: BTreeMap<String, usize>,
    pub decisions: Vec<ReconciliationDecision>,
    pub exceptions: Vec<ReconciliationException>,
}

#[derive(thiserror::Error, Debug)]
pub enum ReconciliationError {
    #[error("exception not found: {0}")]
    ExceptionNotFound(ExceptionId),
    #[error("exception already closed: {0}")]
    AlreadyClosed(ExceptionId),
}

pub struct ReconciliationEngine {
    pub config: ReconciliationConfig,
}

impl Default for ReconciliationEngine {
    fn default() -> Self {
        Self::new(ReconciliationConfig::default())
    }
}

impl ReconciliationEngine {
    pub fn new(config: ReconciliationConfig) -> Self {
        Self { config }
    }

    pub fn reconcile(
        &self,
        events: &[PaymentEvent],
        bank_lines: &[BankStatementLine],
        ledger: &Ledger,
        run_id: ReconciliationId,
        created_at: i64,
    ) -> ReconciliationReport {
        // Group journals by event_id and extract payment_ref -> journals
        let mut journals_by_event: HashMap<EventId, Vec<&JournalTransaction>> = HashMap::new();
        for j in &ledger.journals {
            if let Some(ev_id) = j.event_id {
                journals_by_event.entry(ev_id).or_default().push(j);
            }
        }

        // Index bank lines by exact payment_ref and normalized ref
        let mut bank_by_ref: HashMap<String, Vec<&BankStatementLine>> = HashMap::new();
        for line in bank_lines {
            bank_by_ref
                .entry(line.payment_ref.clone())
                .or_default()
                .push(line);
        }

        let mut consumed_bank_ids: HashSet<StatementLineId> = HashSet::new();
        // Pass 1: Reserve all bank lines that have an exact payment_ref match with a gateway event
        // so fuzzy matching never steals another transaction's exact settlement line.
        let gateway_refs: HashSet<&str> = events.iter().map(|e| e.payment_ref.as_str()).collect();
        let mut exact_reserved_bank_ids: HashSet<StatementLineId> = HashSet::new();
        for line in bank_lines {
            if gateway_refs.contains(line.payment_ref.as_str()) {
                exact_reserved_bank_ids.insert(line.id);
            }
        }

        let mut decisions = Vec::new();
        let mut exceptions = Vec::new();

        for ev in events {
            let ledger_journals = journals_by_event
                .get(&ev.event_id)
                .cloned()
                .unwrap_or_default();
            let ledger_journal_ids: Vec<JournalId> = ledger_journals.iter().map(|j| j.id).collect();
            let ledger_amount_minor = if ledger_journals.is_empty() {
                None
            } else {
                // Sum total debit side for the event's currency
                let sum: i64 = ledger_journals
                    .iter()
                    .flat_map(|j| j.entries.iter())
                    .filter(|e| e.side == EntrySide::Debit && e.money.currency == ev.currency)
                    .map(|e| e.money.amount_minor)
                    .sum();
                Some(sum)
            };

            // 1. Missing in Ledger check
            if ledger_journals.is_empty() {
                let bank_matches = bank_by_ref
                    .get(&ev.payment_ref)
                    .cloned()
                    .unwrap_or_default();
                for b in &bank_matches {
                    consumed_bank_ids.insert(b.id);
                }
                let bank_sum = if bank_matches.is_empty() {
                    None
                } else {
                    Some(bank_matches.iter().map(|b| b.amount_minor).sum())
                };
                let dec = ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::MissingInLedger,
                    strategy: "LEDGER_LOOKUP".to_string(),
                    confidence_score: 0.99,
                    tolerance_used: "none".to_string(),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: bank_matches.iter().map(|b| b.id).collect(),
                    matched_journal_ids: vec![],
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: bank_sum,
                    ledger_amount_minor: None,
                    currency: ev.currency,
                    evidence: vec![format!(
                        "Gateway event {} ({}) has no posted ledger journal",
                        ev.event_id, ev.payment_ref
                    )],
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
                continue;
            }

            // 2. Match against bank statement lines (exact ref first, then unreserved fuzzy ref)
            let mut matched_lines = bank_by_ref
                .get(&ev.payment_ref)
                .cloned()
                .unwrap_or_default();
            let mut used_fuzzy = false;

            if matched_lines.is_empty() {
                let fuzzy_matches: Vec<&BankStatementLine> = bank_lines
                    .iter()
                    .filter(|b| {
                        !consumed_bank_ids.contains(&b.id)
                            && !exact_reserved_bank_ids.contains(&b.id)
                    })
                    .filter(|b| b.currency == ev.currency && b.amount_minor == ev.amount_minor)
                    .filter(|b| {
                        levenshtein(
                            &normalize_ref(&b.payment_ref),
                            &normalize_ref(&ev.payment_ref),
                        ) <= self.config.max_fuzzy_distance
                    })
                    .collect();
                if !fuzzy_matches.is_empty() {
                    matched_lines = fuzzy_matches;
                    used_fuzzy = true;
                }
            }

            if matched_lines.is_empty() {
                let dec = ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::MissingInBank,
                    strategy: "EXACT_AND_FUZZY_REF".to_string(),
                    confidence_score: 0.95,
                    tolerance_used: format!("fuzzy<={}", self.config.max_fuzzy_distance),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: vec![],
                    matched_journal_ids: ledger_journal_ids,
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: None,
                    ledger_amount_minor,
                    currency: ev.currency,
                    evidence: vec![format!(
                        "No bank settlement line found for payment_ref {} (amount {} {})",
                        ev.payment_ref, ev.amount_minor, ev.currency
                    )],
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
                continue;
            }

            for b in &matched_lines {
                consumed_bank_ids.insert(b.id);
            }

            let bank_line_ids: Vec<StatementLineId> = matched_lines.iter().map(|b| b.id).collect();
            let total_bank_amount: i64 = matched_lines.iter().map(|b| b.amount_minor).sum();
            let mut evidence = Vec::new();

            // Check duplicate settlement: >1 line where each line alone equals full amount or sum exceeds gateway
            if matched_lines.len() > 1 && total_bank_amount > ev.amount_minor {
                evidence.push(format!(
                    "Detected {} bank settlement lines totaling {} {} vs gateway {} {}",
                    matched_lines.len(),
                    total_bank_amount,
                    ev.currency,
                    ev.amount_minor,
                    ev.currency
                ));
                let dec = ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::DuplicateSettlement,
                    strategy: "DUPLICATE_SETTLEMENT_CHECK".to_string(),
                    confidence_score: 0.98,
                    tolerance_used: "none".to_string(),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: bank_line_ids,
                    matched_journal_ids: ledger_journal_ids,
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: Some(total_bank_amount),
                    ledger_amount_minor,
                    currency: ev.currency,
                    evidence,
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
                continue;
            }

            // Fuzzy reference mismatch check
            if used_fuzzy {
                evidence.push(format!(
                    "Fuzzy reference match: gateway '{}' vs bank '{}'",
                    ev.payment_ref, matched_lines[0].payment_ref
                ));
                let dec = ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::ReferenceMismatch,
                    strategy: "FUZZY_LEVENSHTEIN".to_string(),
                    confidence_score: 0.78,
                    tolerance_used: format!("max_distance={}", self.config.max_fuzzy_distance),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: bank_line_ids,
                    matched_journal_ids: ledger_journal_ids,
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: Some(total_bank_amount),
                    ledger_amount_minor,
                    currency: ev.currency,
                    evidence,
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
                continue;
            }

            // Currency mismatch
            if matched_lines.iter().any(|b| b.currency != ev.currency) {
                evidence.push(format!(
                    "Currency mismatch: gateway {} vs bank {}",
                    ev.currency, matched_lines[0].currency
                ));
                let dec = ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::AmountMismatch,
                    strategy: "CURRENCY_CHECK".to_string(),
                    confidence_score: 0.99,
                    tolerance_used: "exact_currency".to_string(),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: bank_line_ids,
                    matched_journal_ids: ledger_journal_ids,
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: Some(total_bank_amount),
                    ledger_amount_minor,
                    currency: ev.currency,
                    evidence,
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
                continue;
            }

            // Amount comparison (supports aggregated settlements + fee deduction tolerance + partial settlements)
            let diff = (ev.amount_minor - total_bank_amount).abs();
            let ledger_matches = ledger_amount_minor == Some(ev.amount_minor);

            if total_bank_amount == ev.amount_minor && ledger_matches {
                // Check timestamp tolerance
                let max_ts_delta = matched_lines
                    .iter()
                    .map(|b| (b.booking_timestamp - ev.event_timestamp).abs())
                    .max()
                    .unwrap_or(0);
                if max_ts_delta > self.config.timestamp_tolerance_secs {
                    evidence.push(format!(
                        "Timestamp delta {}s exceeds tolerance {}s",
                        max_ts_delta, self.config.timestamp_tolerance_secs
                    ));
                    let dec = ReconciliationDecision {
                        payment_ref: ev.payment_ref.clone(),
                        category: DiscrepancyCategory::TimestampMismatch,
                        strategy: "TIMESTAMP_WINDOW".to_string(),
                        confidence_score: 0.85,
                        tolerance_used: format!("{}s", self.config.timestamp_tolerance_secs),
                        rule_version: self.config.rule_version.clone(),
                        matched_gateway_event_id: Some(ev.event_id),
                        matched_bank_line_ids: bank_line_ids,
                        matched_journal_ids: ledger_journal_ids,
                        gateway_amount_minor: Some(ev.amount_minor),
                        bank_amount_minor: Some(total_bank_amount),
                        ledger_amount_minor,
                        currency: ev.currency,
                        evidence,
                    };
                    exceptions.push(decision_to_exception(run_id, &dec));
                    decisions.push(dec);
                } else {
                    let strategy = if matched_lines.len() > 1 {
                        "AGGREGATED_THREE_WAY"
                    } else {
                        "EXACT_THREE_WAY"
                    };
                    evidence.push(format!(
                        "Matched gateway {}, bank ({} line(s)), and ledger ({} {})",
                        ev.payment_ref,
                        matched_lines.len(),
                        ev.amount_minor,
                        ev.currency
                    ));
                    decisions.push(ReconciliationDecision {
                        payment_ref: ev.payment_ref.clone(),
                        category: DiscrepancyCategory::FullyMatched,
                        strategy: strategy.to_string(),
                        confidence_score: 1.0,
                        tolerance_used: format!("ts<={}s", self.config.timestamp_tolerance_secs),
                        rule_version: self.config.rule_version.clone(),
                        matched_gateway_event_id: Some(ev.event_id),
                        matched_bank_line_ids: bank_line_ids,
                        matched_journal_ids: ledger_journal_ids,
                        gateway_amount_minor: Some(ev.amount_minor),
                        bank_amount_minor: Some(total_bank_amount),
                        ledger_amount_minor,
                        currency: ev.currency,
                        evidence,
                    });
                }
            } else if diff <= self.config.fee_tolerance_minor
                && total_bank_amount > 0
                && ledger_matches
            {
                evidence.push(format!(
                    "Matched within fee tolerance ({} minor <= {} minor)",
                    diff, self.config.fee_tolerance_minor
                ));
                decisions.push(ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::FullyMatched,
                    strategy: "FEE_TOLERANCE_THREE_WAY".to_string(),
                    confidence_score: 0.94,
                    tolerance_used: format!("fee<={}", self.config.fee_tolerance_minor),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: bank_line_ids,
                    matched_journal_ids: ledger_journal_ids,
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: Some(total_bank_amount),
                    ledger_amount_minor,
                    currency: ev.currency,
                    evidence,
                });
            } else if total_bank_amount > 0
                && total_bank_amount < ev.amount_minor
                && diff * 100 >= ev.amount_minor * 20
            {
                // >=20% shortfall treated as partial settlement
                evidence.push(format!(
                    "Partial settlement: bank settled {} {} of {} {} ({:.1}%)",
                    total_bank_amount,
                    ev.currency,
                    ev.amount_minor,
                    ev.currency,
                    (total_bank_amount as f64 / ev.amount_minor as f64) * 100.0
                ));
                let dec = ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::PartialSettlement,
                    strategy: "PARTIAL_SETTLEMENT_RATIO".to_string(),
                    confidence_score: 0.92,
                    tolerance_used: "shortfall>=20%".to_string(),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: bank_line_ids,
                    matched_journal_ids: ledger_journal_ids,
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: Some(total_bank_amount),
                    ledger_amount_minor,
                    currency: ev.currency,
                    evidence,
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
            } else {
                evidence.push(format!(
                    "Amount mismatch: gateway={} bank={} ledger={:?} {}",
                    ev.amount_minor, total_bank_amount, ledger_amount_minor, ev.currency
                ));
                let dec = ReconciliationDecision {
                    payment_ref: ev.payment_ref.clone(),
                    category: DiscrepancyCategory::AmountMismatch,
                    strategy: "EXACT_AMOUNT_CHECK".to_string(),
                    confidence_score: 0.97,
                    tolerance_used: format!("fee<={}", self.config.fee_tolerance_minor),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: Some(ev.event_id),
                    matched_bank_line_ids: bank_line_ids,
                    matched_journal_ids: ledger_journal_ids,
                    gateway_amount_minor: Some(ev.amount_minor),
                    bank_amount_minor: Some(total_bank_amount),
                    ledger_amount_minor,
                    currency: ev.currency,
                    evidence,
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
            }
        }

        // 3. Bank statement lines missing in gateway
        for line in bank_lines {
            if !consumed_bank_ids.contains(&line.id) {
                let dec = ReconciliationDecision {
                    payment_ref: line.payment_ref.clone(),
                    category: DiscrepancyCategory::MissingInGateway,
                    strategy: "BANK_ORPHAN_SCAN".to_string(),
                    confidence_score: 0.99,
                    tolerance_used: "none".to_string(),
                    rule_version: self.config.rule_version.clone(),
                    matched_gateway_event_id: None,
                    matched_bank_line_ids: vec![line.id],
                    matched_journal_ids: vec![],
                    gateway_amount_minor: None,
                    bank_amount_minor: Some(line.amount_minor),
                    ledger_amount_minor: None,
                    currency: line.currency,
                    evidence: vec![format!(
                        "Bank line {} ({}) for {} {} has no matching gateway event",
                        line.statement_ref, line.payment_ref, line.amount_minor, line.currency
                    )],
                };
                exceptions.push(decision_to_exception(run_id, &dec));
                decisions.push(dec);
            }
        }

        let mut category_counts: BTreeMap<String, usize> = BTreeMap::new();
        for d in &decisions {
            *category_counts
                .entry(d.category.as_str().to_string())
                .or_insert(0) += 1;
        }
        let matched_count = decisions
            .iter()
            .filter(|d| d.category == DiscrepancyCategory::FullyMatched)
            .count();
        let exception_count = exceptions.len();

        ReconciliationReport {
            run_id,
            rule_version: self.config.rule_version.clone(),
            created_at,
            total_gateway_events: events.len(),
            total_bank_lines: bank_lines.len(),
            total_ledger_journals: ledger.journals.len(),
            matched_count,
            exception_count,
            category_counts,
            decisions,
            exceptions,
        }
    }

    pub fn resolve_exception(
        exceptions: &mut [ReconciliationException],
        id: ExceptionId,
        resolved_by: impl Into<String>,
        note: impl Into<String>,
        ignore: bool,
        resolved_at: i64,
    ) -> Result<ReconciliationException, ReconciliationError> {
        let ex = exceptions
            .iter_mut()
            .find(|e| e.id == id)
            .ok_or(ReconciliationError::ExceptionNotFound(id))?;
        if ex.status != ExceptionStatus::Open {
            return Err(ReconciliationError::AlreadyClosed(id));
        }
        ex.status = if ignore {
            ExceptionStatus::Ignored
        } else {
            ExceptionStatus::Resolved
        };
        ex.resolved_by = Some(resolved_by.into());
        ex.resolution_note = Some(note.into());
        ex.resolved_at = Some(resolved_at);
        Ok(ex.clone())
    }
}

fn decision_to_exception(
    run_id: ReconciliationId,
    d: &ReconciliationDecision,
) -> ReconciliationException {
    ReconciliationException {
        id: ExceptionId::deterministic(&format!(
            "exc:{run_id}:{}:{}",
            d.payment_ref,
            d.category.as_str()
        )),
        run_id,
        payment_ref: d.payment_ref.clone(),
        category: d.category,
        status: ExceptionStatus::Open,
        gateway_amount_minor: d.gateway_amount_minor,
        bank_amount_minor: d.bank_amount_minor,
        ledger_amount_minor: d.ledger_amount_minor,
        currency: d.currency,
        strategy: d.strategy.clone(),
        confidence_score: d.confidence_score,
        evidence: d.evidence.clone(),
        resolution_note: None,
        resolved_by: None,
        resolved_at: None,
    }
}

fn normalize_ref(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_uppercase())
        .collect()
}

fn levenshtein(a: &str, b: &str) -> usize {
    let a_chars: Vec<char> = a.chars().collect();
    let b_chars: Vec<char> = b.chars().collect();
    let m = a_chars.len();
    let n = b_chars.len();
    let mut dp = vec![vec![0usize; n + 1]; m + 1];
    for (i, row) in dp.iter_mut().enumerate() {
        row[0] = i;
    }
    for (j, cell) in dp[0].iter_mut().enumerate() {
        *cell = j;
    }
    for i in 1..=m {
        for j in 1..=n {
            let cost = usize::from(a_chars[i - 1] != b_chars[j - 1]);
            dp[i][j] = (dp[i - 1][j] + 1)
                .min(dp[i][j - 1] + 1)
                .min(dp[i - 1][j - 1] + cost);
        }
    }
    dp[m][n]
}

#[cfg(test)]
mod tests {
    use super::*;
    use paisa_ingestion::{event_to_journal, parse_mt940_statement, SyntheticWorkloadGenerator};
    use paisa_ledger::StandardAccounts;

    #[test]
    fn reconciles_three_way_and_detects_all_discrepancy_types() {
        let ds = SyntheticWorkloadGenerator::generate(25, 1_764_900_000);
        let mut ledger = Ledger::new();
        for c in [Currency::USD, Currency::INR, Currency::EUR, Currency::GBP] {
            StandardAccounts::deterministic(c).install(&mut ledger, c, 1_764_800_000);
        }
        for ev in &ds.events {
            ledger.post(event_to_journal(ev).unwrap()).unwrap();
        }

        let engine = ReconciliationEngine::default();
        let mut report = engine.reconcile(
            &ds.events,
            &ds.bank_lines,
            &ledger,
            ReconciliationId::deterministic("run-1"),
            1_764_905_000,
        );

        assert_eq!(report.total_gateway_events, 25);
        assert!(report.matched_count >= 18);
        assert!(report.category_counts.contains_key("MISSING_IN_BANK"));
        assert!(report.category_counts.contains_key("AMOUNT_MISMATCH"));
        assert!(report.category_counts.contains_key("PARTIAL_SETTLEMENT"));
        assert!(report.category_counts.contains_key("DUPLICATE_SETTLEMENT"));
        assert!(report.category_counts.contains_key("MISSING_IN_GATEWAY"));

        let first_exc = report.exceptions[0].id;
        let resolved = ReconciliationEngine::resolve_exception(
            &mut report.exceptions,
            first_exc,
            "ops@paisa.local",
            "Verified via manual bank portal",
            false,
            1_764_906_000,
        )
        .unwrap();
        assert_eq!(resolved.status, ExceptionStatus::Resolved);
    }

    #[test]
    fn mt940_debit_does_not_match_a_capture() {
        // The second amount is smaller than the default fee tolerance.
        for amount in [250050, 20] {
            let mut ds = SyntheticWorkloadGenerator::generate(1, 1_764_900_000);
            ds.events[0].amount_minor = amount;
            ds.events[0].currency = Currency::USD;
            // The generated fee would exceed the small amount.
            ds.events[0].metadata.clear();
            let mut ledger = Ledger::new();
            StandardAccounts::deterministic(Currency::USD).install(
                &mut ledger,
                Currency::USD,
                1_764_800_000,
            );
            ledger
                .post(event_to_journal(&ds.events[0]).unwrap())
                .unwrap();

            let mt940 = format!(
                ":61:261205D{},{:02}NTRFPAY-00001\n:86:Settlement PAY-00001\n",
                amount / 100,
                amount % 100
            );
            let bank = parse_mt940_statement(&mt940, "swift").unwrap();
            let report = ReconciliationEngine::default().reconcile(
                &ds.events,
                &bank,
                &ledger,
                ReconciliationId::deterministic("run-debit"),
                1_764_905_000,
            );

            assert_eq!(report.matched_count, 0);
            assert_eq!(report.decisions[0].bank_amount_minor, Some(-amount));
            assert_eq!(
                report.decisions[0].category,
                DiscrepancyCategory::AmountMismatch
            );
        }
    }
}
