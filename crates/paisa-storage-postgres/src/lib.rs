//! PostgreSQL storage for Paisa-rs.
//!
//! This adapter implements the same [`LedgerRepository`] trait as the in-memory engine, so the
//! ledger, the idempotency guard and the transactional outbox behave identically whether the
//! process holds state in RAM or in Postgres. The semantics that matter live in the database:
//!
//! * the event id is unique, so the same gateway event cannot be stored twice;
//! * `(scope, key)` is the primary key of the idempotency table, and inserting it is the gate that
//!   serialises two concurrent ingests of the same payment — the loser is recorded as a duplicate
//!   rather than posting a second journal;
//! * the event, its journal, its entries, its idempotency record and its outbox row are written in
//!   one transaction, so a crash cannot leave a posted journal with no event behind it.

use async_trait::async_trait;
use paisa_core::{
    Account, AccountId, CoreError, Currency, EntrySide, EventId, JournalId, PaymentEvent,
};
use paisa_ingestion::event_to_journal;
use paisa_ledger::{Ledger, StandardAccounts};
use paisa_storage::{IngestOutcome, LedgerRepository, StorageError};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::Row;
use uuid::Uuid;

/// Schema applied by [`PgRepository::migrate`]. Kept as a file so the same DDL can be reviewed and
/// applied by hand with `psql` if needed.
pub const SCHEMA_SQL: &str = include_str!("../migrations/0001_init.sql");

#[derive(Clone)]
pub struct PgRepository {
    pool: PgPool,
}

fn backend(err: sqlx::Error) -> StorageError {
    StorageError::Backend(err.to_string())
}

fn account_type_str(account: &Account) -> String {
    format!("{:?}", account.account_type).to_lowercase()
}

fn side_str(side: EntrySide) -> &'static str {
    match side {
        EntrySide::Debit => "debit",
        EntrySide::Credit => "credit",
    }
}

impl PgRepository {
    /// Connects to `url`, for example `postgres://paisa@127.0.0.1:55432/paisa`.
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(url)
            .await
            .map_err(backend)?;
        Ok(Self { pool })
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Applies the schema. Safe to run more than once.
    pub async fn migrate(&self) -> Result<(), StorageError> {
        sqlx::raw_sql(SCHEMA_SQL)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }

    /// Installs the deterministic standard chart of accounts for every supported currency, the same
    /// rows the in-memory engine starts with. Returns the number of accounts written.
    pub async fn seed_standard_accounts(&self) -> Result<usize, StorageError> {
        // The same chart the in-memory engine installs at construction: one set of standard
        // accounts per supported currency, at the same deterministic ids.
        let mut ledger = Ledger::new();
        for currency in SUPPORTED_CURRENCIES {
            StandardAccounts::deterministic(currency).install(&mut ledger, currency, 1_764_800_000);
        }
        let mut written = 0usize;
        for account in ledger.accounts.values() {
            let doc = serde_json::to_value(account).map_err(StorageError::Serde)?;
            let inserted = sqlx::query(
                "INSERT INTO accounts (id, code, name, account_type, parent_id, currency, non_negative, created_at, doc)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT (id) DO NOTHING",
            )
            .bind(account.id.0)
            .bind(&account.code)
            .bind(&account.name)
            .bind(account_type_str(account))
            .bind(account.parent_id.map(|p| p.0))
            .bind(account.currency.code())
            .bind(account.non_negative)
            .bind(account.created_at)
            .bind(doc)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
            written += inserted.rows_affected() as usize;
        }
        Ok(written)
    }

    /// Outbox rows still waiting to be published, oldest first.
    pub async fn pending_outbox(
        &self,
    ) -> Result<Vec<(Uuid, String, serde_json::Value)>, StorageError> {
        let rows = sqlx::query(
            "SELECT id, topic, payload FROM outbox WHERE status = 'pending' ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    r.get::<Uuid, _>("id"),
                    r.get::<String, _>("topic"),
                    r.get("payload"),
                )
            })
            .collect())
    }

    /// Marks an outbox row published. Used by the Kafka phase.
    pub async fn mark_published(&self, id: Uuid, at_ts: i64) -> Result<(), StorageError> {
        sqlx::query("UPDATE outbox SET status = 'published', published_at = $2 WHERE id = $1")
            .bind(id)
            .bind(at_ts)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }

    /// Duplicate attempts recorded by the idempotency guard.
    pub async fn duplicate_count(&self) -> Result<i64, StorageError> {
        let row = sqlx::query("SELECT count(*) AS n FROM duplicate_logs")
            .fetch_one(&self.pool)
            .await
            .map_err(backend)?;
        Ok(row.get::<i64, _>("n"))
    }
}

#[async_trait]
impl LedgerRepository for PgRepository {
    async fn ingest_event(
        &self,
        event: PaymentEvent,
        now_ts: i64,
    ) -> Result<IngestOutcome, StorageError> {
        event.validate()?;
        let journal = event_to_journal(&event)?;
        if !journal.is_balanced() {
            return Err(StorageError::Core(CoreError::Unbalanced));
        }

        let mut tx = self.pool.begin().await.map_err(backend)?;

        // The idempotency insert is the gate: the primary key makes two concurrent ingests of the
        // same payment serialise here, and the loser sees zero rows affected.
        let claimed = sqlx::query(
            "INSERT INTO idempotency_keys (scope, key, event_id, journal_id, created_at)
             VALUES ('payment', $1, $2, $3, $4)
             ON CONFLICT (scope, key) DO NOTHING",
        )
        .bind(&event.idempotency_key)
        .bind(event.event_id.0)
        .bind(journal.id.0)
        .bind(now_ts)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;

        if claimed.rows_affected() == 0 {
            let row = sqlx::query(
                "SELECT event_id, journal_id FROM idempotency_keys WHERE scope = 'payment' AND key = $1",
            )
            .bind(&event.idempotency_key)
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
            let original_event: Uuid = row.get("event_id");
            let original_journal: Uuid = row.get("journal_id");
            sqlx::query(
                "INSERT INTO duplicate_logs (id, scope, key, original_event_id, duplicate_event_id, detected_at)
                 VALUES ($1, 'payment', $2, $3, $4, $5)",
            )
            .bind(Uuid::new_v4())
            .bind(&event.idempotency_key)
            .bind(original_event)
            .bind(event.event_id.0)
            .bind(now_ts)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            tx.commit().await.map_err(backend)?;
            return Ok(IngestOutcome::Duplicate {
                idempotency_key: event.idempotency_key,
                original_event_id: EventId::from_uuid(original_event),
                original_journal_id: JournalId::from_uuid(original_journal),
            });
        }

        // Every account the journal touches has to exist before the entries can reference it.
        for entry in &journal.entries {
            let known: Option<(i32,)> = sqlx::query_as("SELECT 1 FROM accounts WHERE id = $1")
                .bind(entry.account_id.0)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
            if known.is_none() {
                return Err(StorageError::Core(CoreError::AccountNotFound(
                    entry.account_id,
                )));
            }
        }

        sqlx::query(
            "INSERT INTO payment_events (event_id, payment_ref, event_type, amount_minor, currency, occurred_at, inserted_at, doc)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(event.event_id.0)
        .bind(&event.payment_ref)
        .bind(&event.event_type)
        .bind(event.amount_minor)
        .bind(event.currency.code())
        .bind(event.event_timestamp)
        .bind(now_ts)
        .bind(serde_json::to_value(&event).map_err(StorageError::Serde)?)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;

        sqlx::query(
            "INSERT INTO journal_transactions (id, idempotency_key, event_id, created_at, doc)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(journal.id.0)
        .bind(&journal.idempotency_key)
        .bind(event.event_id.0)
        .bind(journal.created_at)
        .bind(serde_json::to_value(&journal).map_err(StorageError::Serde)?)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;

        for (seq, entry) in journal.entries.iter().enumerate() {
            sqlx::query(
                "INSERT INTO journal_entries (journal_id, seq, account_id, side, amount_minor, currency)
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(journal.id.0)
            .bind(seq as i32)
            .bind(entry.account_id.0)
            .bind(side_str(entry.side))
            .bind(entry.money.amount_minor)
            .bind(entry.money.currency.code())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }

        let outbox_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO outbox (id, topic, partition_key, payload, status, created_at)
             VALUES ($1, 'paisa.ledger.posted', $2, $3, 'pending', $4)",
        )
        .bind(outbox_id)
        .bind(&event.payment_ref)
        .bind(serde_json::json!({
            "event_id": event.event_id,
            "journal_id": journal.id,
            "payment_ref": event.payment_ref,
            "amount_minor": event.amount_minor,
            "currency": event.currency,
        }))
        .bind(now_ts)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;

        tx.commit().await.map_err(backend)?;

        Ok(IngestOutcome::Posted {
            event_id: event.event_id,
            journal_id: journal.id,
        })
    }

    async fn list_events(&self) -> Vec<PaymentEvent> {
        let rows = sqlx::query("SELECT doc FROM payment_events ORDER BY seq")
            .fetch_all(&self.pool)
            .await
            .unwrap_or_default();
        rows.into_iter()
            .filter_map(|r| serde_json::from_value::<PaymentEvent>(r.get("doc")).ok())
            .collect()
    }

    async fn list_accounts(&self) -> Vec<Account> {
        let rows = sqlx::query("SELECT doc FROM accounts ORDER BY code, currency")
            .fetch_all(&self.pool)
            .await
            .unwrap_or_default();
        rows.into_iter()
            .filter_map(|r| serde_json::from_value::<Account>(r.get("doc")).ok())
            .collect()
    }

    async fn get_account_balance(&self, id: AccountId) -> Result<i64, StorageError> {
        // One statement, one snapshot: the account and its entries are read together, so a posting
        // that commits while this runs cannot produce a balance that never existed, and a missing
        // account is a missing row rather than a separate existence check that could race a delete.
        let row = sqlx::query(
            "SELECT
                 a.account_type,
                 COALESCE(SUM(CASE e.side WHEN 'debit' THEN e.amount_minor ELSE 0 END), 0)::bigint AS debits,
                 COALESCE(SUM(CASE e.side WHEN 'credit' THEN e.amount_minor ELSE 0 END), 0)::bigint AS credits
             FROM accounts a
             LEFT JOIN journal_entries e ON e.account_id = a.id
             WHERE a.id = $1
             GROUP BY a.account_type",
        )
        .bind(id.0)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;

        let Some(row) = row else {
            return Err(StorageError::NotFound(format!("account {id}")));
        };
        let account_type: String = row.get("account_type");
        let debits: i64 = row.get("debits");
        let credits: i64 = row.get("credits");
        // The in-memory ledger reports a debit-normal balance for assets and expenses, and a
        // credit-normal balance for liabilities, equity and revenue. Match it exactly.
        let debit_normal = matches!(account_type.as_str(), "asset" | "expense");
        Ok(if debit_normal {
            debits - credits
        } else {
            credits - debits
        })
    }
}

/// Currency codes the standard chart covers.
pub const SUPPORTED_CURRENCIES: [Currency; 4] =
    [Currency::USD, Currency::INR, Currency::EUR, Currency::GBP];
