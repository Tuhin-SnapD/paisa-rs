use paisa_core::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountTotals {
    pub debits: i64,
    pub credits: i64,
}

impl AccountTotals {
    pub fn net_for_type(&self, account_type: AccountType) -> Option<i64> {
        if account_type.is_debit_normal() {
            self.debits.checked_sub(self.credits)
        } else {
            self.credits.checked_sub(self.debits)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountStatementEntry {
    pub journal_id: JournalId,
    pub idempotency_key: String,
    pub event_id: Option<EventId>,
    pub description: String,
    pub side: EntrySide,
    pub money: Money,
    pub running_balance: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerSnapshot {
    pub as_of_ts: i64,
    pub journal_count: usize,
    pub balances: BTreeMap<(AccountId, Currency), i64>,
    pub state_hash: StateHash,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrityReport {
    pub valid: bool,
    pub journals_checked: usize,
    pub accounts_checked: usize,
    pub unbalanced_journals: Vec<JournalId>,
    pub balance_mismatches: Vec<(AccountId, Currency)>,
    pub negative_violations: Vec<(AccountId, Currency)>,
    pub duplicate_idempotency_keys: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ledger {
    pub accounts: BTreeMap<AccountId, Account>,
    pub totals: BTreeMap<(AccountId, Currency), AccountTotals>,
    pub journals: Vec<JournalTransaction>,
    pub idempotency: BTreeSet<String>,
    pub reversed_journals: BTreeMap<JournalId, JournalId>,
}

impl Default for Ledger {
    fn default() -> Self {
        Self::new()
    }
}

impl Ledger {
    pub fn new() -> Self {
        Self {
            accounts: BTreeMap::new(),
            totals: BTreeMap::new(),
            journals: Vec::new(),
            idempotency: BTreeSet::new(),
            reversed_journals: BTreeMap::new(),
        }
    }

    pub fn create_account(&mut self, account: Account) {
        let key = (account.id, account.currency);
        self.accounts.insert(account.id, account);
        self.totals.entry(key).or_default();
    }

    pub fn create_account_simple(
        &mut self,
        id: AccountId,
        code: impl Into<String>,
        name: impl Into<String>,
        account_type: AccountType,
        currency: Currency,
        non_negative: bool,
        created_at: i64,
    ) {
        self.create_account(Account::new(
            id,
            code,
            name,
            account_type,
            currency,
            non_negative,
            created_at,
        ));
    }

    /// Atomically validates and posts a double-entry journal transaction.
    pub fn post(&mut self, tx: JournalTransaction) -> Result<(), CoreError> {
        if tx.entries.is_empty() {
            return Err(CoreError::EmptyJournal);
        }
        if !tx.is_balanced() {
            return Err(CoreError::Unbalanced);
        }
        if self.idempotency.contains(&tx.idempotency_key) {
            return Err(CoreError::DuplicateIdempotency);
        }

        let mut staged = self.totals.clone();

        for entry in &tx.entries {
            let account = self
                .accounts
                .get(&entry.account_id)
                .ok_or(CoreError::AccountNotFound(entry.account_id))?;

            let key = (entry.account_id, entry.money.currency);
            let current = staged.entry(key).or_default();

            match entry.side {
                EntrySide::Debit => {
                    current.debits = current
                        .debits
                        .checked_add(entry.money.amount_minor)
                        .ok_or(CoreError::Overflow)?;
                }
                EntrySide::Credit => {
                    current.credits = current
                        .credits
                        .checked_add(entry.money.amount_minor)
                        .ok_or(CoreError::Overflow)?;
                }
            }

            let net = current
                .net_for_type(account.account_type)
                .ok_or(CoreError::Overflow)?;
            if account.non_negative && net < 0 {
                return Err(CoreError::NegativeBalance);
            }
        }

        self.totals = staged;
        self.idempotency.insert(tx.idempotency_key.clone());
        self.journals.push(tx);
        Ok(())
    }

    /// Creates and posts a compensating reversal journal without mutating history.
    pub fn reverse_journal(
        &mut self,
        original_id: JournalId,
        new_id: JournalId,
        idempotency_key: impl Into<String>,
        created_at: i64,
    ) -> Result<JournalTransaction, CoreError> {
        if self.reversed_journals.contains_key(&original_id) {
            return Err(CoreError::AlreadyReversed(original_id));
        }
        let original = self
            .journals
            .iter()
            .find(|j| j.id == original_id)
            .cloned()
            .ok_or(CoreError::JournalNotFound(original_id))?;

        let reversal = original.reversed(new_id, idempotency_key, created_at);
        self.post(reversal.clone())?;
        self.reversed_journals.insert(original_id, reversal.id);
        Ok(reversal)
    }

    pub fn balance_in(&self, id: &AccountId, currency: Currency) -> Result<i64, CoreError> {
        let account = self.accounts.get(id).ok_or(CoreError::AccountNotFound(*id))?;
        let totals = self.totals.get(&(*id, currency)).copied().unwrap_or_default();
        totals
            .net_for_type(account.account_type)
            .ok_or(CoreError::Overflow)
    }

    /// Returns the balance in the account's primary currency, or 0 if not found.
    pub fn balance(&self, id: &AccountId) -> i64 {
        let Some(account) = self.accounts.get(id) else {
            return 0;
        };
        self.balance_in(id, account.currency).unwrap_or(0)
    }

    /// Returns rolled-up balance including descendant child accounts in the given currency.
    pub fn hierarchy_balance(&self, root_id: &AccountId, currency: Currency) -> Result<i64, CoreError> {
        if !self.accounts.contains_key(root_id) {
            return Err(CoreError::AccountNotFound(*root_id));
        }
        let mut total: i64 = self.balance_in(root_id, currency)?;
        for (child_id, account) in &self.accounts {
            if account.parent_id == Some(*root_id) {
                let child_bal = self.hierarchy_balance(child_id, currency)?;
                total = total.checked_add(child_bal).ok_or(CoreError::Overflow)?;
            }
        }
        Ok(total)
    }

    /// Historical balance query reconstructed strictly from journals up to `as_of_ts`.
    pub fn balance_at(
        &self,
        id: &AccountId,
        currency: Currency,
        as_of_ts: i64,
    ) -> Result<i64, CoreError> {
        let account = self.accounts.get(id).ok_or(CoreError::AccountNotFound(*id))?;
        let mut totals = AccountTotals::default();
        for journal in &self.journals {
            if journal.created_at > as_of_ts {
                continue;
            }
            for entry in &journal.entries {
                if entry.account_id == *id && entry.money.currency == currency {
                    match entry.side {
                        EntrySide::Debit => {
                            totals.debits = totals
                                .debits
                                .checked_add(entry.money.amount_minor)
                                .ok_or(CoreError::Overflow)?;
                        }
                        EntrySide::Credit => {
                            totals.credits = totals
                                .credits
                                .checked_add(entry.money.amount_minor)
                                .ok_or(CoreError::Overflow)?;
                        }
                    }
                }
            }
        }
        totals
            .net_for_type(account.account_type)
            .ok_or(CoreError::Overflow)
    }

    /// Generates an auditable account statement with running balance.
    pub fn statement(
        &self,
        id: &AccountId,
        from_ts: Option<i64>,
        to_ts: Option<i64>,
    ) -> Result<Vec<AccountStatementEntry>, CoreError> {
        let account = self.accounts.get(id).ok_or(CoreError::AccountNotFound(*id))?;
        let mut running_by_currency: BTreeMap<Currency, i64> = BTreeMap::new();
        let mut out = Vec::new();

        for journal in &self.journals {
            for entry in &journal.entries {
                if entry.account_id != *id {
                    continue;
                }
                let signed_delta = if account.account_type.is_debit_normal() {
                    match entry.side {
                        EntrySide::Debit => entry.money.amount_minor,
                        EntrySide::Credit => -entry.money.amount_minor,
                    }
                } else {
                    match entry.side {
                        EntrySide::Credit => entry.money.amount_minor,
                        EntrySide::Debit => -entry.money.amount_minor,
                    }
                };

                let running = running_by_currency.entry(entry.money.currency).or_insert(0);
                *running = running
                    .checked_add(signed_delta)
                    .ok_or(CoreError::Overflow)?;

                let after_from = from_ts.map_or(true, |f| journal.created_at >= f);
                let before_to = to_ts.map_or(true, |t| journal.created_at <= t);
                if after_from && before_to {
                    out.push(AccountStatementEntry {
                        journal_id: journal.id,
                        idempotency_key: journal.idempotency_key.clone(),
                        event_id: journal.event_id,
                        description: journal.description.clone(),
                        side: entry.side,
                        money: entry.money,
                        running_balance: *running,
                        created_at: journal.created_at,
                    });
                }
            }
        }
        Ok(out)
    }

    pub fn snapshot(&self, as_of_ts: i64) -> Result<LedgerSnapshot, CoreError> {
        let mut balances = BTreeMap::new();
        for (id, acc) in &self.accounts {
            let bal = self.balance_at(id, acc.currency, as_of_ts)?;
            balances.insert((*id, acc.currency), bal);
        }
        let journal_count = self
            .journals
            .iter()
            .filter(|j| j.created_at <= as_of_ts)
            .count();
        Ok(LedgerSnapshot {
            as_of_ts,
            journal_count,
            balances,
            state_hash: self.state_hash(),
        })
    }

    /// Independent ledger integrity verifier: recomputes all totals from immutable journals.
    pub fn verify_integrity(&self) -> IntegrityReport {
        let mut recomputed: BTreeMap<(AccountId, Currency), AccountTotals> = BTreeMap::new();
        let mut unbalanced_journals = Vec::new();
        let mut seen_keys = BTreeSet::new();
        let mut duplicate_idempotency_keys = Vec::new();

        for j in &self.journals {
            if !j.is_balanced() {
                unbalanced_journals.push(j.id);
            }
            if !seen_keys.insert(j.idempotency_key.clone()) {
                duplicate_idempotency_keys.push(j.idempotency_key.clone());
            }
            for e in &j.entries {
                let t = recomputed.entry((e.account_id, e.money.currency)).or_default();
                match e.side {
                    EntrySide::Debit => t.debits += e.money.amount_minor,
                    EntrySide::Credit => t.credits += e.money.amount_minor,
                }
            }
        }

        let mut all_keys: BTreeSet<(AccountId, Currency)> = self.totals.keys().copied().collect();
        all_keys.extend(recomputed.keys().copied());

        let mut balance_mismatches = Vec::new();
        let mut negative_violations = Vec::new();

        for key in all_keys {
            let stored = self.totals.get(&key).copied().unwrap_or_default();
            let rec = recomputed.get(&key).copied().unwrap_or_default();
            if stored != rec {
                balance_mismatches.push(key);
            }
            if let Some(acc) = self.accounts.get(&key.0) {
                if acc.non_negative && rec.net_for_type(acc.account_type).unwrap_or(-1) < 0 {
                    negative_violations.push(key);
                }
            }
        }

        let valid = unbalanced_journals.is_empty()
            && balance_mismatches.is_empty()
            && negative_violations.is_empty()
            && duplicate_idempotency_keys.is_empty();

        IntegrityReport {
            valid,
            journals_checked: self.journals.len(),
            accounts_checked: self.accounts.len(),
            unbalanced_journals,
            balance_mismatches,
            negative_violations,
            duplicate_idempotency_keys,
        }
    }

    pub fn is_integrity_valid(&self) -> bool {
        self.verify_integrity().valid
    }

    /// Computes a deterministic SHA-256 state hash of accounts, balances, and journals.
    pub fn state_hash(&self) -> StateHash {
        #[derive(Serialize)]
        struct CanonicalBalance {
            account_id: AccountId,
            currency: Currency,
            debits: i64,
            credits: i64,
        }
        #[derive(Serialize)]
        struct CanonicalState<'a> {
            accounts: &'a BTreeMap<AccountId, Account>,
            balances: Vec<CanonicalBalance>,
            journals: Vec<&'a JournalTransaction>,
        }

        let balances = self
            .totals
            .iter()
            .map(|((account_id, currency), t)| CanonicalBalance {
                account_id: *account_id,
                currency: *currency,
                debits: t.debits,
                credits: t.credits,
            })
            .collect();

        let mut journals: Vec<&JournalTransaction> = self.journals.iter().collect();
        journals.sort_by(|a, b| a.created_at.cmp(&b.created_at).then_with(|| a.id.cmp(&b.id)));

        let state = CanonicalState {
            accounts: &self.accounts,
            balances,
            journals,
        };
        let bytes = serde_json::to_vec(&state).expect("canonical ledger serialization");
        StateHash::from_canonical_bytes(&bytes, self.journals.len(), self.accounts.len())
    }
}

/// Standard deterministic chart of accounts for payment processing & three-way reconciliation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandardAccounts {
    pub gateway_clearing: AccountId,
    pub bank_settlement: AccountId,
    pub merchant_payable: AccountId,
    pub gateway_fees: AccountId,
    pub platform_revenue: AccountId,
    pub equity_seed: AccountId,
}

impl StandardAccounts {
    pub fn deterministic(currency: Currency) -> Self {
        let c = currency.code();
        Self {
            gateway_clearing: AccountId::deterministic(&format!("acc:gateway_clearing:{c}")),
            bank_settlement: AccountId::deterministic(&format!("acc:bank_settlement:{c}")),
            merchant_payable: AccountId::deterministic(&format!("acc:merchant_payable:{c}")),
            gateway_fees: AccountId::deterministic(&format!("acc:gateway_fees:{c}")),
            platform_revenue: AccountId::deterministic(&format!("acc:platform_revenue:{c}")),
            equity_seed: AccountId::deterministic(&format!("acc:equity_seed:{c}")),
        }
    }

    pub fn install(&self, ledger: &mut Ledger, currency: Currency, created_at: i64) {
        ledger.create_account_simple(
            self.gateway_clearing,
            "1010",
            format!("Gateway Clearing ({currency})"),
            AccountType::Asset,
            currency,
            true,
            created_at,
        );
        ledger.create_account_simple(
            self.bank_settlement,
            "1020",
            format!("Bank Settlement ({currency})"),
            AccountType::Asset,
            currency,
            true,
            created_at,
        );
        ledger.create_account_simple(
            self.merchant_payable,
            "2010",
            format!("Merchant Payable ({currency})"),
            AccountType::Liability,
            currency,
            false,
            created_at,
        );
        ledger.create_account_simple(
            self.gateway_fees,
            "5010",
            format!("Gateway Fee Expense ({currency})"),
            AccountType::Expense,
            currency,
            true,
            created_at,
        );
        ledger.create_account_simple(
            self.platform_revenue,
            "4010",
            format!("Platform Fee Revenue ({currency})"),
            AccountType::Revenue,
            currency,
            false,
            created_at,
        );
        ledger.create_account_simple(
            self.equity_seed,
            "3010",
            format!("System Seed Equity ({currency})"),
            AccountType::Equity,
            currency,
            false,
            created_at,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posts_balanced_journal_and_enforces_invariants() {
        let mut ledger = Ledger::new();
        let std_acc = StandardAccounts::deterministic(Currency::USD);
        std_acc.install(&mut ledger, Currency::USD, 1_700_000_000);

        let tx = JournalTransaction {
            id: JournalId::deterministic("j-1"),
            idempotency_key: "idem-1".into(),
            event_id: Some(EventId::deterministic("ev-1")),
            description: "Capture payment".into(),
            reversal_of: None,
            entries: vec![
                JournalEntry::debit(std_acc.gateway_clearing, Money::new(10_000, Currency::USD)),
                JournalEntry::credit(std_acc.merchant_payable, Money::new(9_700, Currency::USD)),
                JournalEntry::credit(std_acc.platform_revenue, Money::new(300, Currency::USD)),
            ],
            created_at: 1_700_000_100,
        };

        assert!(ledger.post(tx.clone()).is_ok());
        assert_eq!(ledger.balance(&std_acc.gateway_clearing), 10_000);
        assert_eq!(ledger.balance(&std_acc.merchant_payable), 9_700);
        assert_eq!(ledger.balance(&std_acc.platform_revenue), 300);
        assert!(ledger.is_integrity_valid());

        // Duplicate idempotency rejected
        assert_eq!(ledger.post(tx), Err(CoreError::DuplicateIdempotency));
    }

    #[test]
    fn rejects_unbalanced_and_negative_non_negative_accounts() {
        let mut ledger = Ledger::new();
        let std_acc = StandardAccounts::deterministic(Currency::INR);
        std_acc.install(&mut ledger, Currency::INR, 100);

        let unbalanced = JournalTransaction {
            id: JournalId::new(),
            idempotency_key: "unbal".into(),
            event_id: None,
            description: "bad".into(),
            reversal_of: None,
            entries: vec![
                JournalEntry::debit(std_acc.gateway_clearing, Money::new(500, Currency::INR)),
                JournalEntry::credit(std_acc.merchant_payable, Money::new(400, Currency::INR)),
            ],
            created_at: 101,
        };
        assert_eq!(ledger.post(unbalanced), Err(CoreError::Unbalanced));

        let overdraft = JournalTransaction {
            id: JournalId::new(),
            idempotency_key: "overdraft".into(),
            event_id: None,
            description: "overdraw bank".into(),
            reversal_of: None,
            entries: vec![
                JournalEntry::debit(std_acc.merchant_payable, Money::new(500, Currency::INR)),
                JournalEntry::credit(std_acc.bank_settlement, Money::new(500, Currency::INR)),
            ],
            created_at: 102,
        };
        assert_eq!(ledger.post(overdraft), Err(CoreError::NegativeBalance));
    }

    #[test]
    fn supports_reversals_and_historical_queries() {
        let mut ledger = Ledger::new();
        let std_acc = StandardAccounts::deterministic(Currency::USD);
        std_acc.install(&mut ledger, Currency::USD, 100);

        let j1 = JournalId::deterministic("j1");
        ledger
            .post(JournalTransaction {
                id: j1,
                idempotency_key: "k1".into(),
                event_id: None,
                description: "Sale".into(),
                reversal_of: None,
                entries: vec![
                    JournalEntry::debit(std_acc.gateway_clearing, Money::new(2500, Currency::USD)),
                    JournalEntry::credit(std_acc.merchant_payable, Money::new(2500, Currency::USD)),
                ],
                created_at: 200,
            })
            .unwrap();

        ledger
            .reverse_journal(j1, JournalId::deterministic("j1-rev"), "k1-rev", 300)
            .unwrap();

        assert_eq!(
            ledger.balance_at(&std_acc.gateway_clearing, Currency::USD, 250).unwrap(),
            2500
        );
        assert_eq!(ledger.balance(&std_acc.gateway_clearing), 0);
        assert_eq!(
            ledger.reverse_journal(j1, JournalId::new(), "k1-rev-2", 400),
            Err(CoreError::AlreadyReversed(j1))
        );
        assert!(ledger.is_integrity_valid());
    }

    mod prop_tests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn prop_balanced_postings_and_duplicates_preserve_invariants(
                amounts in proptest::collection::vec(100i64..100_000, 1..40),
                reverse_first in any::<bool>()
            ) {
                let mut ledger = Ledger::new();
                let acc = StandardAccounts::deterministic(Currency::USD);
                acc.install(&mut ledger, Currency::USD, 1_764_800_000);

                let mut total_gross = 0i64;
                for (i, amt) in amounts.iter().enumerate() {
                    let fee = amt / 40;
                    let net = amt - fee;
                    let tx = JournalTransaction {
                        id: JournalId::deterministic(&format!("prop-j-{i}")),
                        idempotency_key: format!("prop-k-{i}"),
                        event_id: None,
                        description: "prop".to_string(),
                        reversal_of: None,
                        entries: vec![
                            JournalEntry::debit(acc.gateway_clearing, Money::new(*amt, Currency::USD)),
                            JournalEntry::credit(acc.merchant_payable, Money::new(net, Currency::USD)),
                            JournalEntry::credit(acc.platform_revenue, Money::new(fee, Currency::USD)),
                        ],
                        created_at: 1_764_900_000 + i as i64,
                    };
                    prop_assert!(ledger.post(tx.clone()).is_ok());
                    // Duplicate idempotency key never mutates state
                    prop_assert_eq!(ledger.post(tx), Err(CoreError::DuplicateIdempotency));
                    total_gross += *amt;
                }

                prop_assert_eq!(ledger.balance(&acc.gateway_clearing), total_gross);
                prop_assert!(ledger.is_integrity_valid());

                if reverse_first {
                    let j0 = JournalId::deterministic("prop-j-0");
                    ledger.reverse_journal(j0, JournalId::deterministic("prop-rev-0"), "prop-rev-0", 1_764_999_999).unwrap();
                    prop_assert_eq!(ledger.balance(&acc.gateway_clearing), total_gross - amounts[0]);
                    prop_assert!(ledger.is_integrity_valid());
                }
            }
        }
    }
}
