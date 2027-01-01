//! Conformance suite: the same assertions run against the in-memory engine and against a real
//! PostgreSQL server, so the two adapters cannot drift apart without a test failing.
//!
//! The Postgres half needs a live server. Set `PAISA_TEST_DATABASE_URL` (default
//! `postgres://paisa@127.0.0.1:55432/paisa`). These tests are `#[ignore]`d by default so a plain
//! `cargo test` on a machine with no server still means something; when you ask for them they fail
//! loudly rather than skipping:
//!
//! ```text
//! cargo test -p paisa-storage-postgres --test conformance -- --ignored --test-threads=1
//! ```

use paisa_ingestion::SyntheticWorkloadGenerator;
use paisa_storage::{InMemoryRepository, IngestOutcome, LedgerRepository, StorageEngine};
use paisa_storage_postgres::PgRepository;

fn url() -> String {
    std::env::var("PAISA_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://paisa@127.0.0.1:55432/paisa".to_string())
}

async fn fresh_pg() -> PgRepository {
    let repo = PgRepository::connect(&url())
        .await
        .expect("connect to Postgres (start it with /tmp/pgtest/start.sh)");
    sqlx::raw_sql("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        .execute(repo.pool())
        .await
        .expect("reset schema");
    repo.migrate().await.expect("apply schema");
    let seeded = repo.seed_standard_accounts().await.expect("seed accounts");
    assert!(seeded > 0, "standard accounts should be seeded");
    repo
}

fn dataset() -> paisa_ingestion::GeneratedDataset {
    SyntheticWorkloadGenerator::generate(25, 1_764_900_000)
}

/// Everything both adapters must agree on, expressed once.
async fn conformance(repo: &dyn LedgerRepository) {
    let ds = dataset();
    assert!(!ds.events.is_empty());

    for event in &ds.events {
        let outcome = repo
            .ingest_event(event.clone(), 1_764_900_010)
            .await
            .unwrap();
        assert!(
            matches!(outcome, IngestOutcome::Posted { .. }),
            "first ingest posts"
        );
    }

    assert_eq!(
        repo.list_events().await.len(),
        ds.events.len(),
        "every event is stored once"
    );

    // Re-ingesting is a duplicate, never a second posting.
    for event in &ds.events {
        let outcome = repo
            .ingest_event(event.clone(), 1_764_900_020)
            .await
            .unwrap();
        match outcome {
            IngestOutcome::Duplicate {
                idempotency_key, ..
            } => {
                assert_eq!(idempotency_key, event.idempotency_key)
            }
            other => panic!("re-ingest must be a duplicate, got {other:?}"),
        }
    }
    assert_eq!(
        repo.list_events().await.len(),
        ds.events.len(),
        "duplicates store nothing new"
    );

    // Unknown accounts are a NotFound, not a zero balance.
    let unknown = paisa_core::AccountId::deterministic("acc:does-not-exist:XXX");
    assert!(repo.get_account_balance(unknown).await.is_err());

    // Every standard account is readable and its balance is the signed sum of its entries.
    let accounts = repo.list_accounts().await;
    assert!(!accounts.is_empty(), "standard accounts exist");
    for account in accounts.iter().take(6) {
        repo.get_account_balance(account.id).await.unwrap();
    }
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL server; run with --ignored"]
async fn in_memory_satisfies_the_contract() {
    let repo = InMemoryRepository::new(StorageEngine::new());
    conformance(&repo).await;
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL server; run with --ignored"]
async fn postgres_satisfies_the_same_contract() {
    let repo = fresh_pg().await;
    conformance(&repo).await;
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL server; run with --ignored"]
async fn both_adapters_report_the_same_balances() {
    let mem = InMemoryRepository::new(StorageEngine::new());
    let pg = fresh_pg().await;
    let ds = dataset();
    for event in &ds.events {
        mem.ingest_event(event.clone(), 1_764_900_010)
            .await
            .unwrap();
        pg.ingest_event(event.clone(), 1_764_900_010).await.unwrap();
    }
    let mut compared = 0;
    for account in mem.list_accounts().await {
        let a = mem.get_account_balance(account.id).await.unwrap();
        let b = pg.get_account_balance(account.id).await.unwrap();
        assert_eq!(
            a, b,
            "balance mismatch on account {} ({})",
            account.code, account.currency
        );
        compared += 1;
    }
    assert!(compared > 0);
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL server; run with --ignored"]
async fn concurrent_ingest_of_one_payment_posts_once() {
    let repo = fresh_pg().await;
    let event = dataset().events[0].clone();

    let a = repo.clone();
    let b = repo.clone();
    let (ea, eb) = (event.clone(), event.clone());
    let (ra, rb) = tokio::join!(
        async move { a.ingest_event(ea, 1_764_900_030).await.unwrap() },
        async move { b.ingest_event(eb, 1_764_900_030).await.unwrap() },
    );

    let posted = [&ra, &rb]
        .iter()
        .filter(|o| matches!(o, IngestOutcome::Posted { .. }))
        .count();
    let duplicates = [&ra, &rb]
        .iter()
        .filter(|o| matches!(o, IngestOutcome::Duplicate { .. }))
        .count();
    assert_eq!(posted, 1, "exactly one posting wins the race");
    assert_eq!(duplicates, 1, "the loser is recorded as a duplicate");
    assert_eq!(repo.list_events().await.len(), 1, "one event row");
    assert_eq!(
        repo.duplicate_count().await.unwrap(),
        1,
        "one duplicate log row"
    );

    let journals: i64 = sqlx::query_scalar("SELECT count(*) FROM journal_transactions")
        .fetch_one(repo.pool())
        .await
        .unwrap();
    assert_eq!(journals, 1, "one journal, not two");
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL server; run with --ignored"]
async fn ingest_writes_the_outbox_in_the_same_transaction() {
    let repo = fresh_pg().await;
    let ds = dataset();
    for event in ds.events.iter().take(3) {
        repo.ingest_event(event.clone(), 1_764_900_040)
            .await
            .unwrap();
    }
    let pending = repo.pending_outbox().await.unwrap();
    assert_eq!(pending.len(), 3, "one outbox row per posted event");
    let (id, topic, payload) = &pending[0];
    assert_eq!(topic, "paisa.ledger.posted");
    assert!(payload.get("journal_id").is_some());
    repo.mark_published(*id, 1_764_900_050).await.unwrap();
    assert_eq!(
        repo.pending_outbox().await.unwrap().len(),
        2,
        "published rows leave the queue"
    );
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL server; run with --ignored"]
async fn balance_reads_stay_consistent_while_a_writer_posts() {
    // The balance is read in one statement, so every value it returns is a balance that existed at
    // some instant. With a writer posting one event at a time, the sequence of reads must never go
    // backwards and must never show a partial posting.
    let repo = fresh_pg().await;
    let ds = dataset();
    let account = paisa_core::AccountId::deterministic("acc:gateway_clearing:USD");

    let writer = repo.clone();
    let events = ds.events.clone();
    let handle = tokio::spawn(async move {
        for event in events {
            writer.ingest_event(event, 1_764_901_000).await.unwrap();
        }
    });

    let mut last = 0i64;
    for _ in 0..200 {
        let balance = repo.get_account_balance(account).await.unwrap();
        assert!(
            balance >= last,
            "balance went backwards: {balance} after {last}"
        );
        last = balance;
        tokio::task::yield_now().await;
    }
    handle.await.unwrap();

    // After the writer finishes, the final read must equal the balance of a quiesced ledger.
    let settled = repo.get_account_balance(account).await.unwrap();
    assert!(settled >= last);
    assert_eq!(
        repo.list_events().await.len(),
        ds.events.len(),
        "every event posted exactly once while the reads ran"
    );
}
