//! Kafka for Paisa-rs: the other half of the transactional outbox.
//!
//! The database commits an event, its journal and an outbox row in one transaction. This crate
//! moves those committed rows onto Kafka and marks them published only after the broker has
//! acknowledged them, so a crash between the commit and the publish leaves the row pending and the
//! next drain picks it up. That is the whole point of the outbox: at-least-once delivery on top of
//! an exactly-once database write.

use chrono::Utc;
use paisa_storage::StorageError;
use rskafka::client::partition::{Compression, PartitionClient, UnknownTopicHandling};
use rskafka::client::ClientBuilder;
use rskafka::record::{Record, RecordAndOffset};
use std::time::Duration;

pub const TOPIC: &str = "paisa.ledger.posted";

fn backend(err: impl std::fmt::Display) -> StorageError {
    StorageError::Backend(err.to_string())
}

/// A connection to one broker set and one topic.
pub struct KafkaBus {
    client: rskafka::client::Client,
    topic: String,
}

impl KafkaBus {
    pub async fn connect(brokers: &[String], topic: &str) -> Result<Self, StorageError> {
        let client = ClientBuilder::new(brokers.to_vec())
            .build()
            .await
            .map_err(backend)?;
        Ok(Self {
            client,
            topic: topic.to_string(),
        })
    }

    /// Creates the topic if the broker does not have it. A topic that already exists is fine; any
    /// other failure surfaces when a partition client is opened.
    pub async fn ensure_topic(
        &self,
        partitions: i32,
        replication: i16,
    ) -> Result<(), StorageError> {
        let controller = self.client.controller_client().map_err(backend)?;
        let _ = controller
            .create_topic(self.topic.clone(), partitions, replication, 5_000)
            .await;
        Ok(())
    }

    async fn partition(&self) -> Result<PartitionClient, StorageError> {
        self.client
            .partition_client(self.topic.clone(), 0, UnknownTopicHandling::Retry)
            .await
            .map_err(backend)
    }

    /// Publishes one record and returns the offset the broker assigned.
    pub async fn publish(&self, key: &str, value: Vec<u8>) -> Result<i64, StorageError> {
        let partition = self.partition().await?;
        let record = Record {
            key: Some(key.as_bytes().to_vec()),
            value: Some(value),
            headers: Default::default(),
            timestamp: Utc::now(),
        };
        let offsets = partition
            .produce(vec![record], Compression::NoCompression)
            .await
            .map_err(backend)?;
        offsets
            .first()
            .copied()
            .ok_or_else(|| StorageError::Backend("broker acknowledged no offset".to_string()))
    }

    /// Reads every record from the start of the partition. Used for replay and by the tests.
    pub async fn read_all(&self, max_bytes: i32) -> Result<Vec<RecordAndOffset>, StorageError> {
        let partition = self.partition().await?;
        let (records, _high_watermark) = partition
            .fetch_records(0, 0..max_bytes, 5_000)
            .await
            .map_err(backend)?;
        Ok(records)
    }

    /// Drains the transactional outbox onto Kafka: publish first, mark published second. A row whose
    /// publish fails stays pending, which is what makes the next drain safe to run.
    pub async fn drain_outbox(
        &self,
        repo: &paisa_storage_postgres::PgRepository,
        now_ts: i64,
    ) -> Result<usize, StorageError> {
        let pending = repo.pending_outbox().await?;
        let mut published = 0usize;
        for (id, _topic, payload) in pending {
            let key = payload
                .get("payment_ref")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            self.publish(&key, payload.to_string().into_bytes()).await?;
            repo.mark_published(id, now_ts).await?;
            published += 1;
        }
        Ok(published)
    }
}

/// Waits for the broker to accept connections, so a test does not race a starting broker.
pub async fn wait_for_broker(brokers: &[String], timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if ClientBuilder::new(brokers.to_vec()).build().await.is_ok() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    false
}
