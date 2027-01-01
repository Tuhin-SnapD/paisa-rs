use async_trait::async_trait;
use paisa_core::*;
use paisa_ingestion::{
    event_to_journal, DeadLetterRecord, DuplicateRecord, IngestionPipeline, RetryPolicy,
};
use paisa_ledger::{Ledger, StandardAccounts};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(thiserror::Error, Debug)]
pub enum StorageError {
    #[error("core error: {0}")]
    Core(#[from] CoreError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("record not found: {0}")]
    NotFound(String),
    #[error("storage backend error: {0}")]
    Backend(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyRecord {
    pub scope: String,
    pub key: String,
    pub event_id: EventId,
    pub journal_id: JournalId,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OutboxStatus {
    Pending,
    Published,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxEntry {
    pub id: OutboxId,
    pub topic: String,
    pub partition_key: String,
    pub payload: serde_json::Value,
    pub status: OutboxStatus,
    pub created_at: i64,
    pub published_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerMessage {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
    pub key: String,
    pub payload: serde_json::Value,
    pub timestamp: i64,
}

/// Kafka-compatible topic & offset broker abstraction for local execution and deterministic tests.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EventBus {
    pub topics: BTreeMap<String, Vec<BrokerMessage>>,
    pub consumer_offsets: BTreeMap<String, u64>,
    pub dlq_messages: Vec<BrokerMessage>,
}

impl EventBus {
    pub fn publish(
        &mut self,
        topic: impl Into<String>,
        key: impl Into<String>,
        payload: serde_json::Value,
        timestamp: i64,
    ) -> BrokerMessage {
        let topic = topic.into();
        let key = key.into();
        let entries = self.topics.entry(topic.clone()).or_default();
        let offset = entries.len() as u64;
        let partition = (key.bytes().fold(0u32, |acc, b| acc.wrapping_add(b as u32))) % 4;
        let msg = BrokerMessage {
            topic,
            partition,
            offset,
            key,
            payload,
            timestamp,
        };
        entries.push(msg.clone());
        msg
    }

    pub fn poll(&self, topic: &str, consumer_group: &str, limit: usize) -> Vec<BrokerMessage> {
        let offset_key = format!("{consumer_group}:{topic}");
        let start = self.consumer_offsets.get(&offset_key).copied().unwrap_or(0) as usize;
        self.topics
            .get(topic)
            .map(|msgs| msgs.iter().skip(start).take(limit).cloned().collect())
            .unwrap_or_default()
    }

    pub fn commit_offset(&mut self, topic: &str, consumer_group: &str, next_offset: u64) {
        let offset_key = format!("{consumer_group}:{topic}");
        self.consumer_offsets.insert(offset_key, next_offset);
    }

    pub fn send_to_dlq(&mut self, msg: BrokerMessage) {
        self.dlq_messages.push(msg);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IngestOutcome {
    Posted {
        event_id: EventId,
        journal_id: JournalId,
    },
    Duplicate {
        idempotency_key: String,
        original_event_id: EventId,
        original_journal_id: JournalId,
    },
}

/// Transactional storage engine uniting payment events, ledger journals, idempotency records,
/// duplicate audit logs, dead-letter queue, bank statement lines, and transactional outbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageEngine {
    pub ledger: Ledger,
    pub events: Vec<PaymentEvent>,
    pub event_index: HashMap<EventId, usize>,
    pub bank_lines: Vec<BankStatementLine>,
    pub idempotency_records: BTreeMap<String, IdempotencyRecord>,
    pub duplicate_logs: Vec<DuplicateRecord>,
    pub dead_letters: Vec<DeadLetterRecord>,
    pub outbox: Vec<OutboxEntry>,
    pub event_bus: EventBus,
    pub reconciliation_runs: Vec<serde_json::Value>,
    pub exceptions: Vec<serde_json::Value>,
    pub replay_runs: Vec<serde_json::Value>,
}

impl Default for StorageEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl StorageEngine {
    pub fn new() -> Self {
        let mut ledger = Ledger::new();
        for currency in [Currency::USD, Currency::INR, Currency::EUR, Currency::GBP] {
            let std_acc = StandardAccounts::deterministic(currency);
            std_acc.install(&mut ledger, currency, 1_764_800_000);
        }
        Self {
            ledger,
            events: Vec::new(),
            event_index: HashMap::new(),
            bank_lines: Vec::new(),
            idempotency_records: BTreeMap::new(),
            duplicate_logs: Vec::new(),
            dead_letters: Vec::new(),
            outbox: Vec::new(),
            event_bus: EventBus::default(),
            reconciliation_runs: Vec::new(),
            exceptions: Vec::new(),
            replay_runs: Vec::new(),
        }
    }

    /// Atomically registers an event, checks durable idempotency, posts to the double-entry ledger,
    /// and writes a transactional outbox entry. Duplicate idempotency keys never double-post.
    pub fn ingest_and_post_event(
        &mut self,
        event: PaymentEvent,
        now_ts: i64,
    ) -> Result<IngestOutcome, StorageError> {
        event.validate()?;

        let scope_key = format!("payment:{}", event.idempotency_key);
        if let Some(existing) = self.idempotency_records.get(&scope_key) {
            let dup = DuplicateRecord {
                idempotency_key: event.idempotency_key.clone(),
                original_event_id: existing.event_id,
                duplicate_event_id: event.event_id,
                detected_at: now_ts,
            };
            self.duplicate_logs.push(dup);
            return Ok(IngestOutcome::Duplicate {
                idempotency_key: event.idempotency_key,
                original_event_id: existing.event_id,
                original_journal_id: existing.journal_id,
            });
        }

        let journal = event_to_journal(&event)?;
        let journal_id = journal.id;
        let event_id = event.event_id;

        // Atomic step: post to ledger first; if it fails, nothing is committed in storage.
        self.ledger.post(journal)?;

        let idx = self.events.len();
        self.event_index.insert(event_id, idx);
        self.events.push(event.clone());

        self.idempotency_records.insert(
            scope_key,
            IdempotencyRecord {
                scope: "payment".to_string(),
                key: event.idempotency_key.clone(),
                event_id,
                journal_id,
                created_at: now_ts,
            },
        );

        let outbox_entry = OutboxEntry {
            id: OutboxId::deterministic(&format!("outbox:{event_id}:{journal_id}")),
            topic: "paisa.ledger.posted".to_string(),
            partition_key: event.payment_ref.clone(),
            payload: serde_json::json!({
                "event_id": event_id,
                "journal_id": journal_id,
                "payment_ref": event.payment_ref,
                "amount_minor": event.amount_minor,
                "currency": event.currency,
            }),
            status: OutboxStatus::Pending,
            created_at: now_ts,
            published_at: None,
        };
        self.outbox.push(outbox_entry);
        self.event_bus.publish(
            "paisa.payments.accepted",
            &event.payment_ref,
            serde_json::to_value(&event)?,
            now_ts,
        );

        Ok(IngestOutcome::Posted {
            event_id,
            journal_id,
        })
    }

    pub fn flush_outbox(&mut self, now_ts: i64) -> usize {
        let mut flushed = 0;
        for entry in &mut self.outbox {
            if entry.status == OutboxStatus::Pending {
                self.event_bus.publish(
                    &entry.topic,
                    &entry.partition_key,
                    entry.payload.clone(),
                    now_ts,
                );
                entry.status = OutboxStatus::Published;
                entry.published_at = Some(now_ts);
                flushed += 1;
            }
        }
        flushed
    }

    pub fn ingest_jsonl_and_post(
        &mut self,
        input: &str,
        now_ts: i64,
    ) -> Result<(usize, usize, usize), StorageError> {
        let mut pipe = IngestionPipeline::new(RetryPolicy::default());
        let batch = pipe.ingest_jsonl(input, now_ts);
        let mut posted = 0usize;
        let mut dups = batch.duplicates.len();
        self.duplicate_logs.extend(batch.duplicates);
        self.dead_letters.extend(batch.dead_letters.clone());
        let dlq_count = batch.dead_letters.len();

        for ev in batch.accepted {
            match self.ingest_and_post_event(ev, now_ts)? {
                IngestOutcome::Posted { .. } => posted += 1,
                IngestOutcome::Duplicate { .. } => dups += 1,
            }
        }
        Ok((posted, dups, dlq_count))
    }

    pub fn add_bank_lines(&mut self, lines: Vec<BankStatementLine>) -> usize {
        let existing_refs: std::collections::HashSet<String> = self
            .bank_lines
            .iter()
            .map(|l| l.statement_ref.clone())
            .collect();
        let mut added = 0;
        for line in lines {
            if !existing_refs.contains(&line.statement_ref) {
                self.bank_lines.push(line);
                added += 1;
            }
        }
        added
    }

    pub fn save_snapshot(&self, path: &Path) -> Result<(), StorageError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let json = serde_json::to_vec_pretty(self)?;
        std::fs::write(path, json)?;
        Ok(())
    }

    pub fn load_snapshot(path: &Path) -> Result<Self, StorageError> {
        let bytes = std::fs::read(path)?;
        Ok(serde_json::from_slice(&bytes)?)
    }
}

#[async_trait]
pub trait LedgerRepository: Send + Sync {
    async fn ingest_event(
        &self,
        event: PaymentEvent,
        now_ts: i64,
    ) -> Result<IngestOutcome, StorageError>;
    async fn list_events(&self) -> Vec<PaymentEvent>;
    async fn list_accounts(&self) -> Vec<Account>;
    async fn get_account_balance(&self, id: AccountId) -> Result<i64, StorageError>;
}

#[derive(Clone)]
pub struct InMemoryRepository {
    pub inner: Arc<RwLock<StorageEngine>>,
}

impl InMemoryRepository {
    pub fn new(engine: StorageEngine) -> Self {
        Self {
            inner: Arc::new(RwLock::new(engine)),
        }
    }
}

#[async_trait]
impl LedgerRepository for InMemoryRepository {
    async fn ingest_event(
        &self,
        event: PaymentEvent,
        now_ts: i64,
    ) -> Result<IngestOutcome, StorageError> {
        let mut guard = self.inner.write().await;
        guard.ingest_and_post_event(event, now_ts)
    }

    async fn list_events(&self) -> Vec<PaymentEvent> {
        let guard = self.inner.read().await;
        guard.events.clone()
    }

    async fn list_accounts(&self) -> Vec<Account> {
        let guard = self.inner.read().await;
        guard.ledger.accounts.values().cloned().collect()
    }

    async fn get_account_balance(&self, id: AccountId) -> Result<i64, StorageError> {
        let guard = self.inner.read().await;
        if !guard.ledger.accounts.contains_key(&id) {
            return Err(StorageError::NotFound(format!("account {id}")));
        }
        Ok(guard.ledger.balance(&id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use paisa_ingestion::SyntheticWorkloadGenerator;

    #[test]
    fn atomic_ingest_posts_once_and_records_outbox_and_duplicates() {
        let mut store = StorageEngine::new();
        let ds = SyntheticWorkloadGenerator::generate(5, 1_764_900_000);
        let ev = ds.events[0].clone();

        let first = store
            .ingest_and_post_event(ev.clone(), 1_764_900_010)
            .unwrap();
        assert!(matches!(first, IngestOutcome::Posted { .. }));
        assert_eq!(store.events.len(), 1);
        assert_eq!(store.outbox.len(), 1);

        let second = store.ingest_and_post_event(ev, 1_764_900_020).unwrap();
        assert!(matches!(second, IngestOutcome::Duplicate { .. }));
        assert_eq!(store.events.len(), 1);
        assert_eq!(store.duplicate_logs.len(), 1);

        let flushed = store.flush_outbox(1_764_900_030);
        assert_eq!(flushed, 1);
        assert!(store.ledger.is_integrity_valid());
    }

    #[test]
    fn event_bus_publishes_polls_and_commits_offsets() {
        let mut bus = EventBus::default();
        bus.publish("payments", "PAY-1", serde_json::json!({"amount": 100}), 1);
        bus.publish("payments", "PAY-2", serde_json::json!({"amount": 200}), 2);

        let batch = bus.poll("payments", "reconciler", 1);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].offset, 0);

        bus.commit_offset("payments", "reconciler", 1);
        let batch2 = bus.poll("payments", "reconciler", 5);
        assert_eq!(batch2.len(), 1);
        assert_eq!(batch2[0].offset, 1);
    }
}
