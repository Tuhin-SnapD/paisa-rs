use paisa_core::*;
use std::collections::BTreeMap;

pub struct Ledger {
    pub accounts: BTreeMap<AccountId, AccountType>,
    pub balances: BTreeMap<AccountId, i64>,
    pub journals: Vec<JournalTransaction>,
    pub idempotency: std::collections::HashSet<String>,
}

impl Ledger {
    pub fn new() -> Self {
        Self { accounts: BTreeMap::new(), balances: BTreeMap::new(), journals: Vec::new(), idempotency: std::collections::HashSet::new() }
    }
    pub fn create_account(&mut self, id: AccountId, ty: AccountType) {
        self.accounts.insert(id.clone(), ty);
        self.balances.insert(id, 0);
    }
    pub fn post(&mut self, tx: JournalTransaction) -> Result<(), CoreError> {
        if !tx.is_balanced() { return Err(CoreError::Unbalanced); }
        if self.idempotency.contains(&tx.idempotency_key) { return Err(CoreError::DuplicateIdempotency); }
        // compute new balances
        let mut new_balances = self.balances.clone();
        for e in &tx.entries {
            let cur = *new_balances.get(&e.account_id).unwrap_or(&0);
            let delta = match e.side { EntrySide::Debit => e.money.amount_minor, EntrySide::Credit => -e.money.amount_minor };
            let nt = cur.checked_add(delta).ok_or(CoreError::Overflow)?;
            // non-negative constraint for asset/liability? enforce non-negative for all for demo
            if nt < 0 { return Err(CoreError::NegativeBalance); }
            new_balances.insert(e.account_id.clone(), nt);
        }
        self.balances = new_balances;
        self.idempotency.insert(tx.idempotency_key.clone());
        self.journals.push(tx);
        Ok(())
    }
    pub fn balance(&self, id: &AccountId) -> i64 {
        *self.balances.get(id).unwrap_or(&0)
    }
    pub fn verify_integrity(&self) -> bool {
        // recompute balances from journals
        let mut recomputed: BTreeMap<AccountId, i64> = BTreeMap::new();
        for j in &self.journals {
            for e in &j.entries {
                let delta = match e.side { EntrySide::Debit => e.money.amount_minor, EntrySide::Credit => -e.money.amount_minor };
                *recomputed.entry(e.account_id.clone()).or_insert(0) += delta;
            }
        }
        for (k,v) in &self.balances {
            if recomputed.get(k).copied().unwrap_or(0) != *v { return false; }
        }
        true
    }
}
