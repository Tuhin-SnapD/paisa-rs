//! Outbox-to-Kafka tests against a real broker and a real Postgres.
//!
//! They are `#[ignore]`d by default so a plain `cargo test` on a machine with no broker still
//! means something, and they fail loudly rather than skipping when you do ask for them. Start the
//! services with /tmp/kafka/start.sh and /tmp/pgtest/start.sh, then run:
//!
//! ```text
//! cargo test -p paisa-kafka --test kafka_outbox -- --ignored --test-threads=1
//! ```

use paisa_ingestion::SyntheticWorkloadGenerator;
use paisa_kafka::{KafkaBus, TOPIC};
use paisa_storage::{IngestOutcome, LedgerRepository};
use paisa_storage_postgres::PgRepository;
use std::time::Duration;

fn brokers() -> Vec<String> {
    vec![std::env::var("PAISA_TEST_KAFKA").unwrap_or_else(|_| "127.0.0.1:9092".to_string())]
}

fn pg_url() -> String {
    std::env::var("PAISA_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://paisa@127.0.0.1:55432/paisa".to_string())
}

async fn fresh_repo() -> PgRepository {
    let repo = PgRepository::connect(&pg_url())
        .await
        .expect("connect to Postgres (start it with /tmp/pgtest/start.sh)");
    sqlx::raw_sql("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        .execute(repo.pool())
        .await
        .expect("reset schema");
    repo.migrate().await.expect("apply schema");
    repo.seed_standard_accounts().await.expect("seed accounts");
    repo
}

/// Each test gets its own topic, so tests running in parallel cannot count each other's records.
async fn bus() -> KafkaBus {
    let brokers = brokers();
    assert!(
        paisa_kafka::wait_for_broker(&brokers, Duration::from_secs(20)).await,
        "Kafka broker not reachable at {brokers:?} (start it with /tmp/kafka/start.sh)"
    );
    let topic = format!("{TOPIC}.test.{}", uuid::Uuid::new_v4().simple());
    let bus = KafkaBus::connect(&brokers, &topic)
        .await
        .expect("connect to Kafka");
    bus.ensure_topic(1, 1).await.expect("ensure topic");
    bus
}

#[tokio::test]
#[ignore = "needs a live Kafka broker and Postgres; run with --ignored"]
async fn outbox_rows_reach_the_broker_and_leave_the_queue() {
    let repo = fresh_repo().await;
    let bus = bus().await;

    let ds = SyntheticWorkloadGenerator::generate(3, 1_764_900_000);
    for event in &ds.events {
        let outcome = repo
            .ingest_event(event.clone(), 1_764_900_100)
            .await
            .unwrap();
        assert!(matches!(outcome, IngestOutcome::Posted { .. }));
    }
    assert_eq!(
        repo.pending_outbox().await.unwrap().len(),
        3,
        "three rows wait in the outbox"
    );

    let published = bus.drain_outbox(&repo, 1_764_900_200).await.unwrap();
    assert_eq!(published, 3, "all three are published");
    assert!(
        repo.pending_outbox().await.unwrap().is_empty(),
        "the queue is empty afterwards"
    );

    let records = bus.read_all(8 * 1024 * 1024).await.unwrap();
    assert_eq!(records.len(), 3, "the broker holds three records");
    for record in &records {
        let payload: serde_json::Value =
            serde_json::from_slice(record.record.value.as_ref().expect("value")).unwrap();
        assert!(
            payload.get("journal_id").is_some(),
            "payload carries the journal id"
        );
        assert!(
            payload.get("event_id").is_some(),
            "payload carries the event id"
        );
        assert!(
            record.record.key.is_some(),
            "records are keyed by payment reference"
        );
    }
}

#[tokio::test]
#[ignore = "needs a live Kafka broker and Postgres; run with --ignored"]
async fn a_crash_before_publish_leaves_the_row_pending_and_the_next_drain_delivers_it() {
    let repo = fresh_repo().await;
    let bus = bus().await;

    let ds = SyntheticWorkloadGenerator::generate(2, 1_764_900_000);
    repo.ingest_event(ds.events[0].clone(), 1_764_900_300)
        .await
        .unwrap();
    // Simulate the crash: the database committed, the process died before publishing.
    assert_eq!(repo.pending_outbox().await.unwrap().len(), 1);
    assert_eq!(
        bus.read_all(1024 * 1024).await.unwrap().len(),
        0,
        "nothing was published"
    );

    // A new process starts and drains: the row is still there, so it is delivered.
    assert_eq!(bus.drain_outbox(&repo, 1_764_900_400).await.unwrap(), 1);
    assert!(repo.pending_outbox().await.unwrap().is_empty());
    assert_eq!(bus.read_all(1024 * 1024).await.unwrap().len(), 1);

    // A second event after recovery is delivered too, and the earlier record is still there.
    repo.ingest_event(ds.events[1].clone(), 1_764_900_500)
        .await
        .unwrap();
    assert_eq!(bus.drain_outbox(&repo, 1_764_900_600).await.unwrap(), 1);
    assert_eq!(bus.read_all(1024 * 1024).await.unwrap().len(), 2);
}

#[tokio::test]
#[ignore = "needs a live Kafka broker and Postgres; run with --ignored"]
async fn draining_twice_does_not_duplicate_delivery() {
    let repo = fresh_repo().await;
    let bus = bus().await;
    let ds = SyntheticWorkloadGenerator::generate(2, 1_764_900_000);
    for event in &ds.events {
        repo.ingest_event(event.clone(), 1_764_900_700)
            .await
            .unwrap();
    }
    assert_eq!(bus.drain_outbox(&repo, 1_764_900_800).await.unwrap(), 2);
    assert_eq!(
        bus.drain_outbox(&repo, 1_764_900_900).await.unwrap(),
        0,
        "nothing left to send"
    );
    assert_eq!(
        bus.read_all(1024 * 1024).await.unwrap().len(),
        2,
        "no duplicate records"
    );
}
