import React, { useEffect, useState } from 'react';
import { ShieldCheck, CheckCircle2 } from 'lucide-react';
import { AccountSummary, api, formatMinor, JournalTransaction, ReplayReport, StateHash } from '../api';

export const LedgerExplorerScreen: React.FC = () => {
  const [accounts, setAccounts] = useState<AccountSummary[]>([]);
  const [journals, setJournals] = useState<JournalTransaction[]>([]);
  const [integrity, setIntegrity] = useState<{
    integrity: ReplayReport['invariant_report'];
    state_hash: StateHash;
  } | null>(null);

  const load = async () => {
    const [acc, jrn, intg] = await Promise.all([
      api.getAccounts(),
      api.getJournals(),
      api.getLedgerIntegrity(),
    ]);
    setAccounts(acc);
    setJournals(jrn);
    setIntegrity(intg);
  };

  useEffect(() => {
    void load();
  }, []);

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4 rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <div className="flex items-center gap-3">
          <ShieldCheck className="h-6 w-6 text-emerald-400" />
          <div>
            <div className="flex items-center gap-2 text-sm font-semibold text-slate-100">
              Double-Entry Integrity Verifier
              {integrity?.integrity.valid && (
                <span className="inline-flex items-center gap-1 rounded bg-emerald-950 px-2 py-0.5 text-xs text-emerald-300 border border-emerald-800/60">
                  <CheckCircle2 className="h-3.5 w-3.5" /> ALL INVARIANTS PASS
                </span>
              )}
            </div>
            <div className="mt-1 font-mono text-xs text-slate-400">
              SHA-256: {integrity?.state_hash.hex || '—'}
            </div>
          </div>
        </div>
        <button
          onClick={load}
          className="rounded-lg bg-emerald-600/20 border border-emerald-500/40 px-3 py-1.5 text-xs font-medium text-emerald-300 hover:bg-emerald-600/30"
        >
          Re-Verify Now
        </button>
      </div>

      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <h3 className="mb-3 text-sm font-semibold text-slate-200">Chart of Accounts & Multi-Currency Balances</h3>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="py-2 pr-3">Code</th>
                <th className="py-2 pr-3">Account</th>
                <th className="py-2 pr-3">Type</th>
                <th className="py-2 pr-3">Debits</th>
                <th className="py-2 pr-3">Credits</th>
                <th className="py-2 pr-3">Net Balance</th>
                <th className="py-2 pr-3">Constraint</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {accounts.map((row) => (
                <tr key={row.account.id} className="hover:bg-slate-800/30">
                  <td className="py-2 pr-3 font-mono text-slate-400">{row.account.code}</td>
                  <td className="py-2 pr-3 font-medium text-slate-200">{row.account.name}</td>
                  <td className="py-2 pr-3">
                    <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[11px] text-slate-300">
                      {row.account.account_type}
                    </span>
                  </td>
                  <td className="py-2 pr-3 font-mono text-slate-300">
                    {formatMinor(row.debits_minor, row.account.currency)}
                  </td>
                  <td className="py-2 pr-3 font-mono text-slate-300">
                    {formatMinor(row.credits_minor, row.account.currency)}
                  </td>
                  <td className="py-2 pr-3 font-mono font-semibold text-emerald-300">
                    {formatMinor(row.balance_minor, row.account.currency)}
                  </td>
                  <td className="py-2 pr-3 text-slate-400">
                    {row.account.non_negative ? 'Non-negative' : 'Unrestricted'}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <h3 className="mb-3 text-sm font-semibold text-slate-200">
          Immutable Posted Journals (Latest {journals.length})
        </h3>
        <div className="space-y-3 max-h-96 overflow-y-auto pr-1">
          {journals.slice(0, 40).map((j) => (
            <div key={j.id} className="rounded-lg border border-slate-800 bg-[#080d17] p-3 text-xs">
              <div className="flex flex-wrap items-center justify-between gap-2 mb-2">
                <span className="font-medium text-slate-200">{j.description}</span>
                <span className="font-mono text-slate-400">{j.idempotency_key}</span>
              </div>
              <div className="grid grid-cols-1 gap-1 sm:grid-cols-3">
                {j.entries.map((e, idx) => (
                  <div
                    key={idx}
                    className="flex items-center justify-between rounded bg-slate-900/80 px-2 py-1 font-mono"
                  >
                    <span className={e.side === 'Debit' ? 'text-emerald-400' : 'text-sky-400'}>
                      {e.side.toUpperCase()}
                    </span>
                    <span className="text-slate-200">
                      {formatMinor(e.money.amount_minor, e.money.currency)}
                    </span>
                  </div>
                ))}
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
};
