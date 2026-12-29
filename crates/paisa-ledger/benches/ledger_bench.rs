use criterion::{criterion_group, criterion_main, Criterion};
use paisa_core::*;
use paisa_ledger::{Ledger, StandardAccounts};
use std::hint::black_box;

fn bench_ledger_posting(c: &mut Criterion) {
    c.bench_function("ledger_post_1000_balanced_journals", |b| {
        b.iter(|| {
            let mut ledger = Ledger::new();
            let acc = StandardAccounts::deterministic(Currency::USD);
            acc.install(&mut ledger, Currency::USD, 1_764_800_000);

            for i in 0..1000i64 {
                let tx = JournalTransaction {
                    id: JournalId::deterministic(&format!("bench-j-{i}")),
                    idempotency_key: format!("bench-k-{i}"),
                    event_id: None,
                    description: "bench".to_string(),
                    reversal_of: None,
                    entries: vec![
                        JournalEntry::debit(
                            acc.gateway_clearing,
                            Money::new(10_000 + i, Currency::USD),
                        ),
                        JournalEntry::credit(
                            acc.merchant_payable,
                            Money::new(9_750 + i, Currency::USD),
                        ),
                        JournalEntry::credit(acc.platform_revenue, Money::new(250, Currency::USD)),
                    ],
                    created_at: 1_764_900_000 + i,
                };
                ledger.post(black_box(tx)).unwrap();
            }
            black_box(ledger.state_hash());
        });
    });
}

criterion_group!(benches, bench_ledger_posting);
criterion_main!(benches);
