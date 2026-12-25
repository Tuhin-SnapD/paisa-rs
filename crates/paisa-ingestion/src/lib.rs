use chrono::{NaiveDate, NaiveTime};
pub use paisa_core::{
    BankStatementLine, CoreError, Currency, EntrySide, EventId, JournalEntry, JournalId,
    JournalTransaction, Money, PaymentEvent, StatementLineId,
};
use paisa_ledger::StandardAccounts;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::str::FromStr;

#[derive(thiserror::Error, Debug)]
pub enum IngestionError {
    #[error("core validation error: {0}")]
    Core(#[from] CoreError),
    #[error("csv parse error: {0}")]
    Csv(#[from] csv::Error),
    #[error("json parse error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("statement format error: {0}")]
    Format(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawPaymentPayload {
    #[serde(default)]
    pub event_id: Option<EventId>,
    pub idempotency_key: String,
    #[serde(default = "default_source")]
    pub source_system: String,
    pub payment_ref: String,
    pub merchant_id: String,
    pub amount_minor: i64,
    pub currency: String,
    #[serde(default = "default_status")]
    pub status: String,
    #[serde(default = "default_event_type")]
    pub event_type: String,
    pub event_timestamp: i64,
    #[serde(default)]
    pub received_timestamp: Option<i64>,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

fn default_source() -> String {
    "gateway".to_string()
}
fn default_status() -> String {
    "CAPTURED".to_string()
}
fn default_event_type() -> String {
    "PAYMENT_CAPTURED".to_string()
}
fn default_schema_version() -> u32 {
    1
}

impl RawPaymentPayload {
    pub fn normalize(self, now_ts: i64) -> Result<PaymentEvent, CoreError> {
        let currency = Currency::from_str(&self.currency)?;
        let event_id = self.event_id.unwrap_or_else(|| {
            EventId::deterministic(&format!("{}:{}", self.source_system, self.idempotency_key))
        });
        let event = PaymentEvent {
            event_id,
            idempotency_key: self.idempotency_key.trim().to_string(),
            source_system: self.source_system.trim().to_ascii_lowercase(),
            payment_ref: self.payment_ref.trim().to_string(),
            merchant_id: self.merchant_id.trim().to_string(),
            amount_minor: self.amount_minor,
            currency,
            status: self.status.trim().to_ascii_uppercase(),
            event_type: self.event_type.trim().to_ascii_uppercase(),
            event_timestamp: self.event_timestamp,
            received_timestamp: self.received_timestamp.unwrap_or(now_ts),
            schema_version: self.schema_version,
            metadata: self.metadata,
        };
        event.validate()?;
        Ok(event)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetterRecord {
    pub line_number: usize,
    pub raw_payload: String,
    pub reason: String,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DuplicateRecord {
    pub idempotency_key: String,
    pub original_event_id: EventId,
    pub duplicate_event_id: EventId,
    pub detected_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestionBatchResult {
    pub accepted: Vec<PaymentEvent>,
    pub duplicates: Vec<DuplicateRecord>,
    pub dead_letters: Vec<DeadLetterRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub base_backoff_ms: u64,
    pub max_backoff_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_backoff_ms: 100,
            max_backoff_ms: 5_000,
        }
    }
}

impl RetryPolicy {
    pub fn backoff_for_attempt(&self, attempt: u32) -> u64 {
        let exp = self.base_backoff_ms.saturating_mul(1u64 << attempt.min(16));
        exp.min(self.max_backoff_ms)
    }
}

#[derive(Debug, Default)]
pub struct IngestionPipeline {
    seen_keys: BTreeMap<String, EventId>,
    pub dead_letters: Vec<DeadLetterRecord>,
    pub duplicates: Vec<DuplicateRecord>,
    pub retry_policy: RetryPolicy,
}

impl IngestionPipeline {
    pub fn new(retry_policy: RetryPolicy) -> Self {
        Self {
            seen_keys: BTreeMap::new(),
            dead_letters: Vec::new(),
            duplicates: Vec::new(),
            retry_policy,
        }
    }

    pub fn ingest_event(&mut self, event: PaymentEvent, now_ts: i64) -> Result<bool, CoreError> {
        event.validate()?;
        if let Some(orig) = self.seen_keys.get(&event.idempotency_key) {
            self.duplicates.push(DuplicateRecord {
                idempotency_key: event.idempotency_key,
                original_event_id: *orig,
                duplicate_event_id: event.event_id,
                detected_at: now_ts,
            });
            return Ok(false);
        }
        self.seen_keys
            .insert(event.idempotency_key.clone(), event.event_id);
        Ok(true)
    }

    pub fn ingest_jsonl(&mut self, input: &str, now_ts: i64) -> IngestionBatchResult {
        let mut accepted = Vec::new();
        let mut duplicates = Vec::new();
        let mut dead_letters = Vec::new();

        for (idx, line) in input.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let parsed = serde_json::from_str::<PaymentEvent>(trimmed).or_else(|_| {
                serde_json::from_str::<RawPaymentPayload>(trimmed)
                    .map_err(|e| e.to_string())
                    .and_then(|raw| raw.normalize(now_ts).map_err(|e| e.to_string()))
            });

            match parsed {
                Ok(ev) => match ev.validate() {
                    Ok(()) => {
                        if let Some(orig) = self.seen_keys.get(&ev.idempotency_key) {
                            let dup = DuplicateRecord {
                                idempotency_key: ev.idempotency_key.clone(),
                                original_event_id: *orig,
                                duplicate_event_id: ev.event_id,
                                detected_at: now_ts,
                            };
                            self.duplicates.push(dup.clone());
                            duplicates.push(dup);
                        } else {
                            self.seen_keys
                                .insert(ev.idempotency_key.clone(), ev.event_id);
                            accepted.push(ev);
                        }
                    }
                    Err(e) => {
                        let dlq = DeadLetterRecord {
                            line_number: idx + 1,
                            raw_payload: trimmed.to_string(),
                            reason: e.to_string(),
                            timestamp: now_ts,
                        };
                        self.dead_letters.push(dlq.clone());
                        dead_letters.push(dlq);
                    }
                },
                Err(reason) => {
                    let dlq = DeadLetterRecord {
                        line_number: idx + 1,
                        raw_payload: trimmed.to_string(),
                        reason,
                        timestamp: now_ts,
                    };
                    self.dead_letters.push(dlq.clone());
                    dead_letters.push(dlq);
                }
            }
        }

        IngestionBatchResult {
            accepted,
            duplicates,
            dead_letters,
        }
    }
}

/// Converts a normalized `PaymentEvent` into a balanced double-entry `JournalTransaction`.
pub fn event_to_journal(event: &PaymentEvent) -> Result<JournalTransaction, CoreError> {
    event.validate()?;
    let accounts = StandardAccounts::deterministic(event.currency);
    let journal_id = JournalId::deterministic(&format!("journal:{}", event.idempotency_key));
    let fee_minor = match event
        .metadata
        .get("fee_minor")
        .and_then(|s| s.parse::<i64>().ok())
    {
        Some(fee_minor) => fee_minor,
        // Default 2.5% platform fee, in checked arithmetic like the rest of
        // the money paths.
        None => {
            event
                .amount_minor
                .checked_mul(25)
                .ok_or(CoreError::Overflow)?
                / 1000
        }
    };

    let entries = match event.event_type.as_str() {
        "SETTLEMENT_RECEIVED" | "BANK_SETTLED" => {
            let net_minor = event
                .amount_minor
                .checked_sub(fee_minor)
                .ok_or(CoreError::Overflow)?;
            let mut list = vec![
                JournalEntry::debit(
                    accounts.bank_settlement,
                    Money::new(net_minor, event.currency),
                ),
                JournalEntry::credit(
                    accounts.gateway_clearing,
                    Money::new(event.amount_minor, event.currency),
                ),
            ];
            if fee_minor > 0 {
                list.push(JournalEntry::debit(
                    accounts.gateway_fees,
                    Money::new(fee_minor, event.currency),
                ));
            }
            list
        }
        "REFUND_INITIATED" | "PAYMENT_REFUNDED" => {
            vec![
                JournalEntry::debit(
                    accounts.merchant_payable,
                    Money::new(event.amount_minor, event.currency),
                ),
                JournalEntry::credit(
                    accounts.gateway_clearing,
                    Money::new(event.amount_minor, event.currency),
                ),
            ]
        }
        _ => {
            let merchant_net = event
                .amount_minor
                .checked_sub(fee_minor)
                .ok_or(CoreError::Overflow)?;
            let mut list = vec![
                JournalEntry::debit(
                    accounts.gateway_clearing,
                    Money::new(event.amount_minor, event.currency),
                ),
                JournalEntry::credit(
                    accounts.merchant_payable,
                    Money::new(merchant_net, event.currency),
                ),
            ];
            if fee_minor > 0 {
                list.push(JournalEntry::credit(
                    accounts.platform_revenue,
                    Money::new(fee_minor, event.currency),
                ));
            }
            list
        }
    };

    Ok(JournalTransaction {
        id: journal_id,
        idempotency_key: event.idempotency_key.clone(),
        event_id: Some(event.event_id),
        description: format!(
            "{} {} ({})",
            event.event_type, event.payment_ref, event.source_system
        ),
        reversal_of: None,
        entries,
        created_at: event.event_timestamp,
    })
}

#[derive(Debug, Deserialize)]
struct CsvStatementRow {
    statement_ref: String,
    payment_ref: String,
    amount_minor: i64,
    #[serde(default)]
    fee_minor: i64,
    currency: String,
    value_date: i64,
    booking_timestamp: i64,
    #[serde(default)]
    description: String,
    #[serde(default)]
    batch_id: Option<String>,
}

/// Parses CSV bank statements with header:
/// `statement_ref,payment_ref,amount_minor,fee_minor,currency,value_date,booking_timestamp,description,batch_id`
pub fn parse_csv_bank_statement(
    input: &str,
    source: &str,
) -> Result<Vec<BankStatementLine>, IngestionError> {
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .flexible(true)
        .from_reader(input.as_bytes());
    let mut lines = Vec::new();
    for result in reader.deserialize::<CsvStatementRow>() {
        let row = result?;
        let currency = Currency::from_str(&row.currency)?;
        lines.push(BankStatementLine {
            id: StatementLineId::deterministic(&format!("{source}:{}", row.statement_ref)),
            source: source.to_string(),
            statement_ref: row.statement_ref,
            payment_ref: row.payment_ref,
            amount_minor: row.amount_minor,
            fee_minor: row.fee_minor,
            currency,
            value_date: row.value_date,
            booking_timestamp: row.booking_timestamp,
            description: row.description,
            batch_id: row.batch_id.filter(|b| !b.is_empty()),
        });
    }
    Ok(lines)
}

fn mt940_timestamp(date: Option<&str>, tag: &str) -> Result<i64, IngestionError> {
    date.filter(|date| date.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|date| NaiveDate::parse_from_str(date, "%y%m%d").ok())
        .map(|date| date.and_time(NaiveTime::MIN).and_utc().timestamp())
        .ok_or_else(|| IngestionError::Format(format!("invalid {tag} date: expected YYMMDD")))
}

/// Parses a lightweight SWIFT MT940 statement excerpt (`:61:` statement lines and `:86:` remittance info).
/// Dates use UTC midnight; years 70–99 mean 1970–1999, and 00–69 mean 2000–2069.
pub fn parse_mt940_statement(
    input: &str,
    source: &str,
) -> Result<Vec<BankStatementLine>, IngestionError> {
    let mut currency = Currency::USD;
    let mut lines = Vec::new();
    let mut pending_61: Option<(i64, i64, String)> = None;

    for raw_line in input.lines() {
        let line = raw_line.trim();
        if let Some(rest) = line.strip_prefix(":60F:") {
            // Format example: C261205USD10000,00
            mt940_timestamp(rest.get(1..7), ":60F:")?;
            if let Some(ccy_str) = rest.get(7..10) {
                if let Ok(c) = Currency::from_str(ccy_str) {
                    currency = c;
                }
            }
        } else if let Some(rest) = line.strip_prefix(":62F:") {
            mt940_timestamp(rest.get(1..7), ":62F:")?;
        } else if let Some(rest) = line.strip_prefix(":61:") {
            let timestamp = mt940_timestamp(rest.get(..6), ":61:")?;
            // Example: 261205C15000NTRFPAY-001
            let amount_start = rest
                .find(['C', 'D'])
                .ok_or_else(|| IngestionError::Format(format!("invalid :61: line: {line}")))?;
            let after_dc = &rest[amount_start + 1..];
            let digits_end = after_dc
                .find(|ch: char| !ch.is_ascii_digit() && ch != ',' && ch != '.')
                .unwrap_or(after_dc.len());
            let amount_str = &after_dc[..digits_end];
            let clean = amount_str.replace(',', ".");
            let magnitude = parse_decimal_minor(&clean)?;
            // D (debit) and RC (reversed credit) take money out of the account.
            let mark = &rest[..=amount_start];
            let is_reversal = mark[..amount_start].ends_with('R');
            let minor = if mark.ends_with('D') != is_reversal {
                -magnitude
            } else {
                magnitude
            };
            let ref_part = after_dc[digits_end..].trim().to_string();
            let stmt_ref = if ref_part.is_empty() {
                format!("MT940-{}", lines.len() + 1)
            } else {
                ref_part
            };
            pending_61 = Some((minor, timestamp, stmt_ref));
        } else if let Some(rest) = line.strip_prefix(":86:") {
            if let Some((amount_minor, ts, stmt_ref)) = pending_61.take() {
                let payment_ref = rest
                    .split_whitespace()
                    .find(|tok| tok.starts_with("PAY-") || tok.starts_with("REF-"))
                    .unwrap_or(&stmt_ref)
                    .to_string();
                lines.push(BankStatementLine {
                    id: StatementLineId::deterministic(&format!("{source}:{stmt_ref}")),
                    source: source.to_string(),
                    statement_ref: stmt_ref,
                    payment_ref,
                    amount_minor,
                    fee_minor: 0,
                    currency,
                    value_date: ts,
                    booking_timestamp: ts,
                    description: rest.to_string(),
                    batch_id: None,
                });
            }
        }
    }

    if let Some((amount_minor, ts, stmt_ref)) = pending_61.take() {
        lines.push(BankStatementLine {
            id: StatementLineId::deterministic(&format!("{source}:{stmt_ref}")),
            source: source.to_string(),
            statement_ref: stmt_ref.clone(),
            payment_ref: stmt_ref,
            amount_minor,
            fee_minor: 0,
            currency,
            value_date: ts,
            booking_timestamp: ts,
            description: "MT940 settlement".to_string(),
            batch_id: None,
        });
    }

    Ok(lines)
}

fn parse_decimal_minor(s: &str) -> Result<i64, IngestionError> {
    let mut parts = s.split('.');
    let major_str = parts.next().unwrap_or("0");
    let minor_str = parts.next().unwrap_or("0");
    let major: i64 = major_str
        .parse()
        .map_err(|_| IngestionError::Format(format!("invalid major amount: {s}")))?;
    let padded = format!("{:0<2}", &minor_str[..minor_str.len().min(2)]);
    let minor: i64 = padded
        .parse()
        .map_err(|_| IngestionError::Format(format!("invalid minor amount: {s}")))?;
    Ok(major * 100 + minor)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeneratedDataset {
    pub events: Vec<PaymentEvent>,
    pub bank_lines: Vec<BankStatementLine>,
    pub raw_jsonl: String,
    pub bank_csv: String,
}

/// Deterministic synthetic workload generator producing normal, duplicate, delayed,
/// out-of-order, and mismatched reconciliation fixtures.
pub struct SyntheticWorkloadGenerator;

impl SyntheticWorkloadGenerator {
    pub fn generate(count: usize, base_ts: i64) -> GeneratedDataset {
        let mut events = Vec::new();
        let mut bank_lines = Vec::new();
        let mut jsonl_lines = Vec::new();
        let mut csv_lines = vec![
            "statement_ref,payment_ref,amount_minor,fee_minor,currency,value_date,booking_timestamp,description,batch_id".to_string(),
        ];

        let merchants = ["m_acme", "m_zenpay", "m_kiranastore", "m_cloudhost"];
        let currencies = [Currency::USD, Currency::INR, Currency::EUR, Currency::GBP];
        let mut used_refs = HashSet::new();

        for i in 0..count {
            let idx = i + 1;
            let currency = currencies[i % currencies.len()];
            let merchant_id = merchants[i % merchants.len()].to_string();
            let payment_ref = format!("PAY-{idx:05}");
            let amount_minor = 1_500 + ((idx as i64 * 733) % 45_000);
            let fee_minor = (amount_minor * 25) / 1000;
            // Deliberately emit some out-of-order event timestamps
            let ts_offset = if idx % 7 == 0 {
                (idx as i64 - 3) * 60
            } else {
                idx as i64 * 60
            };
            let event_ts = base_ts + ts_offset;
            let received_ts = event_ts + if idx % 5 == 0 { 180 } else { 2 };

            let mut metadata = BTreeMap::new();
            metadata.insert("fee_minor".to_string(), fee_minor.to_string());
            metadata.insert("channel".to_string(), "card".to_string());

            let ev = PaymentEvent {
                event_id: EventId::deterministic(&format!("synth-ev-{idx}")),
                idempotency_key: format!("idem-{payment_ref}-cap"),
                source_system: "stripe_sim".to_string(),
                payment_ref: payment_ref.clone(),
                merchant_id,
                amount_minor,
                currency,
                status: "CAPTURED".to_string(),
                event_type: "PAYMENT_CAPTURED".to_string(),
                event_timestamp: event_ts,
                received_timestamp: received_ts,
                schema_version: 1,
                metadata,
            };

            jsonl_lines.push(serde_json::to_string(&ev).expect("serialize event"));
            events.push(ev.clone());

            // Inject realistic duplicate every 12th record in JSONL
            if idx % 12 == 0 {
                jsonl_lines.push(serde_json::to_string(&ev).expect("serialize duplicate"));
            }

            // Inject realistic bank statement patterns:
            // - idx % 15 == 0 -> missing in bank
            // - idx % 17 == 0 -> amount mismatch (-200 minor)
            // - idx % 19 == 0 -> partial settlement (60%)
            // - idx % 23 == 0 -> duplicate settlement
            if idx % 15 != 0 {
                let bank_amount = if idx % 17 == 0 {
                    amount_minor - 200
                } else if idx % 19 == 0 {
                    (amount_minor * 60) / 100
                } else {
                    amount_minor
                };
                let stmt_ref = format!("BNK-{idx:05}");
                let line = BankStatementLine {
                    id: StatementLineId::deterministic(&format!("hdfc_sim:{stmt_ref}")),
                    source: "hdfc_sim".to_string(),
                    statement_ref: stmt_ref.clone(),
                    payment_ref: payment_ref.clone(),
                    amount_minor: bank_amount,
                    fee_minor,
                    currency,
                    value_date: event_ts + 3600,
                    booking_timestamp: event_ts + 3600,
                    description: format!("Settlement for {payment_ref}"),
                    batch_id: Some(format!("BATCH-{}", (idx / 10) + 1)),
                };
                csv_lines.push(format!(
                    "{},{},{},{},{},{},{},{},{}",
                    line.statement_ref,
                    line.payment_ref,
                    line.amount_minor,
                    line.fee_minor,
                    line.currency,
                    line.value_date,
                    line.booking_timestamp,
                    line.description,
                    line.batch_id.clone().unwrap_or_default()
                ));
                bank_lines.push(line.clone());

                if idx % 23 == 0 {
                    let dup_stmt = format!("BNK-{idx:05}-DUP");
                    let dup_line = BankStatementLine {
                        id: StatementLineId::deterministic(&format!("hdfc_sim:{dup_stmt}")),
                        statement_ref: dup_stmt,
                        ..line
                    };
                    csv_lines.push(format!(
                        "{},{},{},{},{},{},{},{},{}",
                        dup_line.statement_ref,
                        dup_line.payment_ref,
                        dup_line.amount_minor,
                        dup_line.fee_minor,
                        dup_line.currency,
                        dup_line.value_date,
                        dup_line.booking_timestamp,
                        dup_line.description,
                        dup_line.batch_id.clone().unwrap_or_default()
                    ));
                    bank_lines.push(dup_line);
                }
            }

            used_refs.insert(payment_ref);
        }

        // Inject 1 bank-only orphan record if count >= 10
        if count >= 10 {
            let orphan = BankStatementLine {
                id: StatementLineId::deterministic("hdfc_sim:BNK-ORPHAN-1"),
                source: "hdfc_sim".to_string(),
                statement_ref: "BNK-ORPHAN-1".to_string(),
                payment_ref: "PAY-ORPHAN-999".to_string(),
                amount_minor: 8_450,
                fee_minor: 0,
                currency: Currency::USD,
                value_date: base_ts + 7200,
                booking_timestamp: base_ts + 7200,
                description: "Unmatched wire credit".to_string(),
                batch_id: Some("BATCH-ORPHAN".to_string()),
            };
            csv_lines.push(format!(
                "{},{},{},{},{},{},{},{},{}",
                orphan.statement_ref,
                orphan.payment_ref,
                orphan.amount_minor,
                orphan.fee_minor,
                orphan.currency,
                orphan.value_date,
                orphan.booking_timestamp,
                orphan.description,
                orphan.batch_id.clone().unwrap_or_default()
            ));
            bank_lines.push(orphan);
        }

        GeneratedDataset {
            events,
            bank_lines,
            raw_jsonl: jsonl_lines.join("\n"),
            bank_csv: csv_lines.join("\n"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_jsonl_deduplicates_and_isolates_dlq() {
        let ds = SyntheticWorkloadGenerator::generate(15, 1_764_900_000);
        let payload = format!("{}\n{{\"bad_json\": true}}", ds.raw_jsonl);
        let mut pipe = IngestionPipeline::new(RetryPolicy::default());
        let res = pipe.ingest_jsonl(&payload, 1_764_900_999);
        assert_eq!(res.accepted.len(), 15);
        assert_eq!(res.duplicates.len(), 1);
        assert_eq!(res.dead_letters.len(), 1);
    }

    #[test]
    fn mt940_uses_each_value_date_at_utc_midnight() {
        let statement = concat!(
            ":60F:C240228EUR100,00\n",
            ":61:2612051206C2,50NTRFREF-1\n:86:Payment REF-1\n",
            ":61:240229C1,25NTRFREF-2\n",
            ":62F:C261206EUR103,75\n",
        );
        let lines = parse_mt940_statement(statement, "swift").unwrap();
        assert_eq!(lines.len(), 2);
        for (line, date, minor) in [
            (&lines[0], 1_796_428_800, 250),
            (&lines[1], 1_709_164_800, 125),
        ] {
            assert_eq!(line.value_date, date);
            assert_eq!(line.booking_timestamp, date);
            assert_eq!(line.currency, Currency::EUR);
            assert_eq!(line.amount_minor, minor);
        }
    }

    #[test]
    fn mt940_rejects_invalid_statement_dates() {
        for statement in [
            ":61:230229C1,00NTRF",
            ":61:12C1,00NTRF",
            ":61:2é1205C1,00NTRF",
            ":60F:C261305EUR100,00",
            ":62F:C260431EUR100,00",
        ] {
            assert!(
                matches!(
                    parse_mt940_statement(statement, "swift"),
                    Err(IngestionError::Format(_))
                ),
                "accepted invalid date: {statement}"
            );
        }
    }

    #[test]
    fn parses_csv_and_mt940_statements() {
        let ds = SyntheticWorkloadGenerator::generate(10, 1_764_900_000);
        let parsed = parse_csv_bank_statement(&ds.bank_csv, "hdfc_sim").unwrap();
        assert_eq!(parsed.len(), ds.bank_lines.len());

        let mt940 = ":20:STMT01\n:60F:C261205USD10000,00\n:61:261205C2500,50NTRFPAY-00001\n:86:Settlement PAY-00001\n";
        let mt_lines = parse_mt940_statement(mt940, "swift").unwrap();
        assert_eq!(mt_lines.len(), 1);
        assert_eq!(mt_lines[0].amount_minor, 250050);
        assert_eq!(mt_lines[0].payment_ref, "PAY-00001");
    }

    #[test]
    fn mt940_debit_credit_marks_set_the_sign() {
        for (mark, expected) in [
            ("C", 250050),
            ("D", -250050),
            ("RC", -250050),
            ("RD", 250050),
        ] {
            let mt940 = format!(":61:261205{mark}2500,50NTRFPAY-00001\n");
            let lines = parse_mt940_statement(&mt940, "swift").unwrap();
            assert_eq!(lines[0].amount_minor, expected, "mark {mark}");
        }
    }
}
