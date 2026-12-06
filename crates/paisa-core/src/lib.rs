use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Currency {
    USD,
    EUR,
    GBP,
    INR,
}

impl Currency {
    pub fn minor_units(&self) -> u32 {
        match self {
            Currency::USD | Currency::EUR | Currency::GBP | Currency::INR => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Money {
    pub amount_minor: i64,
    pub currency: Currency,
}

impl Money {
    pub fn new(amount_minor: i64, currency: Currency) -> Self {
        Self { amount_minor, currency }
    }
    pub fn checked_add(self, rhs: Self) -> Option<Self> {
        if self.currency != rhs.currency { return None; }
        Some(Self { amount_minor: self.amount_minor.checked_add(rhs.amount_minor)?, currency: self.currency })
    }
    pub fn checked_sub(self, rhs: Self) -> Option<Self> {
        if self.currency != rhs.currency { return None; }
        Some(Self { amount_minor: self.amount_minor.checked_sub(rhs.amount_minor)?, currency: self.currency })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountType {
    Asset,
    Liability,
    Equity,
    Revenue,
    Expense,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountId(pub Uuid);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalId(pub Uuid);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventId(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntrySide {
    Debit,
    Credit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalEntry {
    pub account_id: AccountId,
    pub side: EntrySide,
    pub money: Money,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalTransaction {
    pub id: JournalId,
    pub idempotency_key: String,
    pub entries: Vec<JournalEntry>,
    pub created_at: i64,
}

impl JournalTransaction {
    pub fn is_balanced(&self) -> bool {
        let mut by_currency = std::collections::BTreeMap::new();
        for e in &self.entries {
            let net = match e.side { EntrySide::Debit => e.money.amount_minor, EntrySide::Credit => -e.money.amount_minor };
            *by_currency.entry(e.money.currency).or_insert(0i64) += net;
        }
        by_currency.values().all(|v| *v == 0)
    }
}

#[derive(thiserror::Error, Debug)]
pub enum CoreError {
    #[error("unbalanced journal")]
    Unbalanced,
    #[error("currency mismatch")]
    CurrencyMismatch,
    #[error("negative balance not allowed")]
    NegativeBalance,
    #[error("duplicate idempotency key")]
    DuplicateIdempotency,
    #[error("arithmetic overflow")]
    Overflow,
}
