# paisa-rs

A double-entry ledger and three-way reconciliation engine in Rust: ingest payment events, post
balanced journals, match gateway transactions against bank settlements, and replay the whole history
to prove it is deterministic.

This crate is the published entry point. It re-exports the workspace's library crates and ships the
`paisa` binary.

```console
cargo install paisa-rs
paisa --help
```

**Status: phases 1-7 are built and proven.** The ledger, ingestion parsers, three-way
reconciliation, deterministic replay, REST API, CLI and dashboard run against an in-process
repository, and PostgreSQL persistence, Kafka outbox streaming, a gRPC server and OpenTelemetry
export are implemented and tested. The integration suites that need a live Postgres, Kafka or OTel
collector are `#[ignore]`d by default and run with `--ignored`; the unit tests run on every push.

## Use it as a library

The types live where they are defined: ledger types come from `paisa::ledger`, and the core types
(`Account`, `Money`, `Currency`, the ids, journal entries) from `paisa::core`.

```rust
use paisa::core::{
    Account, AccountId, AccountType, Currency, JournalEntry, JournalId, JournalTransaction, Money,
};
use paisa::ledger::Ledger;

let mut ledger = Ledger::new();
let cash = AccountId::new();
let sales = AccountId::new();
ledger.create_account(Account::new(cash, "1000", "Cash", AccountType::Asset, Currency::INR, true, 0));
ledger.create_account(Account::new(sales, "4000", "Sales", AccountType::Revenue, Currency::INR, false, 0));

ledger
    .post(JournalTransaction {
        id: JournalId::new(),
        idempotency_key: "invoice-1".to_string(),
        event_id: None,
        description: "invoice 1".to_string(),
        reversal_of: None,
        entries: vec![
            JournalEntry::debit(cash, Money::new(125_000, Currency::INR)),
            JournalEntry::credit(sales, Money::new(125_000, Currency::INR)),
        ],
        created_at: 0,
    })
    .expect("balanced journal");

assert_eq!(ledger.journals.len(), 1);
```

Full documentation, the architecture and the current limitations are in the
[repository](https://github.com/Tuhin-SnapD/paisa-rs).
