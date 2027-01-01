//! Core types for the paisa-rs ledger: money, accounts, journals, payment events and the errors
//! they return.
//!
//! Everything here is plain data plus the invariants that make it safe to post: a [`Money`] carries
//! an integer minor amount and a [`Currency`], a [`JournalTransaction`] is balanced or it is
//! rejected, and the id types ([`AccountId`], [`JournalId`], [`EventId`]) are UUIDs that can be
//! derived deterministically from a seed with [`AccountId::deterministic`] and its siblings.
//!
//! This crate is re-exported as `paisa::core` from the `paisa-rs` facade, which is what most
//! callers depend on.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

/// Deterministic namespace UUID for Paisa-rs v5 identifiers.
pub const PAISA_UUID_NAMESPACE: Uuid = Uuid::from_bytes([
    0x70, 0x61, 0x69, 0x73, 0x61, 0x2d, 0x72, 0x73, 0x2d, 0x64, 0x65, 0x74, 0x65, 0x72, 0x6d, 0x01,
]);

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

    pub fn code(&self) -> &'static str {
        match self {
            Currency::USD => "USD",
            Currency::EUR => "EUR",
            Currency::GBP => "GBP",
            Currency::INR => "INR",
        }
    }
}

impl fmt::Display for Currency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl FromStr for Currency {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "USD" => Ok(Currency::USD),
            "EUR" => Ok(Currency::EUR),
            "GBP" => Ok(Currency::GBP),
            "INR" => Ok(Currency::INR),
            other => Err(CoreError::Validation(format!(
                "unsupported currency: {other}"
            ))),
        }
    }
}

/// Monetary value strictly represented in integer minor units (e.g., cents, paise).
/// Floating-point arithmetic is never used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Money {
    pub amount_minor: i64,
    pub currency: Currency,
}

impl Money {
    pub fn new(amount_minor: i64, currency: Currency) -> Self {
        Self {
            amount_minor,
            currency,
        }
    }

    pub fn zero(currency: Currency) -> Self {
        Self {
            amount_minor: 0,
            currency,
        }
    }

    pub fn is_zero(&self) -> bool {
        self.amount_minor == 0
    }

    pub fn is_negative(&self) -> bool {
        self.amount_minor < 0
    }

    pub fn abs(self) -> Option<Self> {
        Some(Self {
            amount_minor: self.amount_minor.checked_abs()?,
            currency: self.currency,
        })
    }

    pub fn checked_neg(self) -> Option<Self> {
        Some(Self {
            amount_minor: self.amount_minor.checked_neg()?,
            currency: self.currency,
        })
    }

    pub fn checked_add(self, rhs: Self) -> Option<Self> {
        if self.currency != rhs.currency {
            return None;
        }
        Some(Self {
            amount_minor: self.amount_minor.checked_add(rhs.amount_minor)?,
            currency: self.currency,
        })
    }

    pub fn checked_sub(self, rhs: Self) -> Option<Self> {
        if self.currency != rhs.currency {
            return None;
        }
        Some(Self {
            amount_minor: self.amount_minor.checked_sub(rhs.amount_minor)?,
            currency: self.currency,
        })
    }
}

impl fmt::Display for Money {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sign = if self.amount_minor < 0 { "-" } else { "" };
        let abs_val = self.amount_minor.unsigned_abs();
        let major = abs_val / 100;
        let minor = abs_val % 100;
        write!(f, "{sign}{major}.{minor:02} {}", self.currency)
    }
}

macro_rules! define_id {
    ($name:ident) => {
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(pub Uuid);

        impl $name {
            pub fn new() -> Self {
                Self(Uuid::new_v4())
            }

            pub fn from_uuid(id: Uuid) -> Self {
                Self(id)
            }

            pub fn deterministic(seed: &str) -> Self {
                Self(Uuid::new_v5(&PAISA_UUID_NAMESPACE, seed.as_bytes()))
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}", self.0)
            }
        }

        impl FromStr for $name {
            type Err = CoreError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Uuid::parse_str(s).map(Self).map_err(|e| {
                    CoreError::Validation(format!("invalid {}: {e}", stringify!($name)))
                })
            }
        }
    };
}

define_id!(AccountId);
define_id!(JournalId);
define_id!(EventId);
define_id!(ReconciliationId);
define_id!(ReplayId);
define_id!(ExceptionId);
define_id!(OutboxId);
define_id!(StatementLineId);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum AccountType {
    Asset,
    Liability,
    Equity,
    Revenue,
    Expense,
}

impl AccountType {
    /// Debit-normal accounts increase with Debits; Credit-normal accounts increase with Credits.
    pub fn normal_side(&self) -> EntrySide {
        match self {
            AccountType::Asset | AccountType::Expense => EntrySide::Debit,
            AccountType::Liability | AccountType::Equity | AccountType::Revenue => {
                EntrySide::Credit
            }
        }
    }

    pub fn is_debit_normal(&self) -> bool {
        self.normal_side() == EntrySide::Debit
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Account {
    pub id: AccountId,
    pub code: String,
    pub name: String,
    pub account_type: AccountType,
    pub parent_id: Option<AccountId>,
    pub currency: Currency,
    pub non_negative: bool,
    pub created_at: i64,
}

impl Account {
    pub fn new(
        id: AccountId,
        code: impl Into<String>,
        name: impl Into<String>,
        account_type: AccountType,
        currency: Currency,
        non_negative: bool,
        created_at: i64,
    ) -> Self {
        Self {
            id,
            code: code.into(),
            name: name.into(),
            account_type,
            parent_id: None,
            currency,
            non_negative,
            created_at,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum EntrySide {
    Debit,
    Credit,
}

impl EntrySide {
    pub fn opposite(&self) -> Self {
        match self {
            EntrySide::Debit => EntrySide::Credit,
            EntrySide::Credit => EntrySide::Debit,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEntry {
    pub account_id: AccountId,
    pub side: EntrySide,
    pub money: Money,
    #[serde(default)]
    pub memo: Option<String>,
}

impl JournalEntry {
    pub fn debit(account_id: AccountId, money: Money) -> Self {
        Self {
            account_id,
            side: EntrySide::Debit,
            money,
            memo: None,
        }
    }

    pub fn credit(account_id: AccountId, money: Money) -> Self {
        Self {
            account_id,
            side: EntrySide::Credit,
            money,
            memo: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalTransaction {
    pub id: JournalId,
    pub idempotency_key: String,
    #[serde(default)]
    pub event_id: Option<EventId>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub reversal_of: Option<JournalId>,
    pub entries: Vec<JournalEntry>,
    pub created_at: i64,
}

impl JournalTransaction {
    /// Checks that total debits equal total credits for every currency present,
    /// using checked arithmetic to prevent overflow, and that all entry amounts are strictly positive.
    pub fn is_balanced(&self) -> bool {
        if self.entries.is_empty() {
            return false;
        }
        let mut by_currency: BTreeMap<Currency, i64> = BTreeMap::new();
        for e in &self.entries {
            if e.money.amount_minor <= 0 {
                return false;
            }
            let signed = match e.side {
                EntrySide::Debit => e.money.amount_minor,
                EntrySide::Credit => match e.money.amount_minor.checked_neg() {
                    Some(v) => v,
                    None => return false,
                },
            };
            let current = by_currency.entry(e.money.currency).or_insert(0i64);
            match current.checked_add(signed) {
                Some(next) => *current = next,
                None => return false,
            }
        }
        by_currency.values().all(|v| *v == 0)
    }

    /// Creates a compensating reversal journal transaction that swaps Debit and Credit on every entry.
    pub fn reversed(
        &self,
        new_id: JournalId,
        idempotency_key: impl Into<String>,
        created_at: i64,
    ) -> Self {
        let entries = self
            .entries
            .iter()
            .map(|e| JournalEntry {
                account_id: e.account_id,
                side: e.side.opposite(),
                money: e.money,
                memo: Some(format!("reversal of {}", self.id)),
            })
            .collect();
        Self {
            id: new_id,
            idempotency_key: idempotency_key.into(),
            event_id: self.event_id,
            description: format!("Reversal of {}: {}", self.id, self.description),
            reversal_of: Some(self.id),
            entries,
            created_at,
        }
    }
}

/// Canonical payment event ingested from gateways, statements, or batch files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentEvent {
    pub event_id: EventId,
    pub idempotency_key: String,
    pub source_system: String,
    pub payment_ref: String,
    pub merchant_id: String,
    pub amount_minor: i64,
    pub currency: Currency,
    pub status: String,
    pub event_type: String,
    pub event_timestamp: i64,
    pub received_timestamp: i64,
    pub schema_version: u32,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl PaymentEvent {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.amount_minor <= 0 {
            return Err(CoreError::InvalidAmount(format!(
                "event {} amount_minor must be positive, got {}",
                self.event_id, self.amount_minor
            )));
        }
        if self.idempotency_key.trim().is_empty() {
            return Err(CoreError::Validation(
                "idempotency_key must not be empty".to_string(),
            ));
        }
        if self.payment_ref.trim().is_empty() {
            return Err(CoreError::Validation(
                "payment_ref must not be empty".to_string(),
            ));
        }
        if self.source_system.trim().is_empty() {
            return Err(CoreError::Validation(
                "source_system must not be empty".to_string(),
            ));
        }
        if self.merchant_id.trim().is_empty() {
            return Err(CoreError::Validation(
                "merchant_id must not be empty".to_string(),
            ));
        }
        if self.schema_version == 0 {
            return Err(CoreError::Validation(
                "schema_version must be >= 1".to_string(),
            ));
        }
        Ok(())
    }

    pub fn money(&self) -> Money {
        Money::new(self.amount_minor, self.currency)
    }
}

/// Canonical bank settlement line parsed from CSV, MT940, or API submissions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BankStatementLine {
    pub id: StatementLineId,
    pub source: String,
    pub statement_ref: String,
    pub payment_ref: String,
    pub amount_minor: i64,
    #[serde(default)]
    pub fee_minor: i64,
    pub currency: Currency,
    pub value_date: i64,
    pub booking_timestamp: i64,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub batch_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DiscrepancyCategory {
    FullyMatched,
    AmountMismatch,
    ReferenceMismatch,
    TimestampMismatch,
    MissingInBank,
    MissingInGateway,
    MissingInLedger,
    PartialSettlement,
    DuplicateSettlement,
    UnknownException,
}

impl DiscrepancyCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            DiscrepancyCategory::FullyMatched => "FULLY_MATCHED",
            DiscrepancyCategory::AmountMismatch => "AMOUNT_MISMATCH",
            DiscrepancyCategory::ReferenceMismatch => "REFERENCE_MISMATCH",
            DiscrepancyCategory::TimestampMismatch => "TIMESTAMP_MISMATCH",
            DiscrepancyCategory::MissingInBank => "MISSING_IN_BANK",
            DiscrepancyCategory::MissingInGateway => "MISSING_IN_GATEWAY",
            DiscrepancyCategory::MissingInLedger => "MISSING_IN_LEDGER",
            DiscrepancyCategory::PartialSettlement => "PARTIAL_SETTLEMENT",
            DiscrepancyCategory::DuplicateSettlement => "DUPLICATE_SETTLEMENT",
            DiscrepancyCategory::UnknownException => "UNKNOWN_EXCEPTION",
        }
    }

    pub fn is_exception(&self) -> bool {
        *self != DiscrepancyCategory::FullyMatched
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateHash {
    pub algorithm: String,
    pub hex: String,
    pub journal_count: usize,
    pub account_count: usize,
}

impl StateHash {
    pub fn from_canonical_bytes(bytes: &[u8], journal_count: usize, account_count: usize) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        Self {
            algorithm: "SHA-256".to_string(),
            hex: hex::encode(hasher.finalize()),
            journal_count,
            account_count,
        }
    }
}

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum CoreError {
    #[error("unbalanced journal")]
    Unbalanced,
    #[error("empty journal")]
    EmptyJournal,
    #[error("currency mismatch")]
    CurrencyMismatch,
    #[error("negative balance not allowed")]
    NegativeBalance,
    #[error("duplicate idempotency key")]
    DuplicateIdempotency,
    #[error("arithmetic overflow")]
    Overflow,
    #[error("account not found: {0}")]
    AccountNotFound(AccountId),
    #[error("journal not found: {0}")]
    JournalNotFound(JournalId),
    #[error("journal already reversed: {0}")]
    AlreadyReversed(JournalId),
    #[error("invalid amount: {0}")]
    InvalidAmount(String),
    #[error("validation error: {0}")]
    Validation(String),
}
