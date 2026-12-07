import React from 'react';
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  CartesianGrid,
  Cell,
} from 'recharts';
import { CheckCircle2, AlertTriangle, ShieldCheck, RefreshCw, Database } from 'lucide-react';
import { OverviewResponse, formatMinor } from '../api';

interface Props {
  overview: OverviewResponse | null;
  loading: boolean;
  onRefresh: () => void;
  onReseed: (count: number) => void;
}

export const OverviewScreen: React.FC<Props> = ({ overview, loading, onRefresh, onReseed }) => {
  if (!overview) {
    return (
      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-8 text-center text-slate-400">
        {loading ? 'Loading control plane overview...' : 'Unable to reach Paisa-rs API.'}
      </div>
    );
  }

  const currencyData = Object.entries(overview.currency_volumes).map(([currency, minor]) => ({
    currency,
    major: Number((minor / 100).toFixed(2)),
    minor,
  }));

  const categoryData = Object.entries(overview.category_breakdown).map(([name, count]) => ({
    name: name.replace(/_/g, ' '),
    raw: name,
    count,
  }));

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-emerald-900/50 bg-[#0d1526] px-4 py-3">
        <div className="flex items-center gap-3">
          <Database className="h-5 w-5 text-emerald-400" />
          <div>
            <div className="flex items-center gap-2 text-sm font-medium text-slate-100">
              <span>Control Plane Dataset:</span>
              <span className="rounded bg-emerald-950 px-2 py-0.5 font-mono text-xs text-emerald-300 border border-emerald-800/60">
                {overview.dataset_mode}
              </span>
            </div>
            <p className="text-xs text-slate-400">
              Every metric below is computed directly from posted ledger journals, reconciliation runs, and replay hashes.
            </p>
          </div>
        </div>
        <div className="flex items-center gap-2">
          <button
            onClick={() => onReseed(120)}
            className="rounded-lg border border-slate-700 bg-slate-800/80 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700 transition"
          >
            Reseed Demo (120)
          </button>
          <button
            onClick={onRefresh}
            className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600/20 border border-emerald-500/40 px-3 py-1.5 text-xs font-medium text-emerald-300 hover:bg-emerald-600/30 transition"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            Refresh
          </button>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-6">
        <KpiCard label="Events Accepted" value={overview.total_events.toLocaleString()} sub={`${overview.duplicates_prevented} dups blocked`} />
        <KpiCard label="Posted Journals" value={overview.total_journals.toLocaleString()} sub={`${overview.total_bank_lines} bank lines`} />
        <KpiCard
          label="3-Way Match Rate"
          value={`${overview.matched_rate_pct.toFixed(1)}%`}
          accent="text-emerald-400"
          sub={overview.latest_reconciliation ? overview.latest_reconciliation.rule_version : 'No runs'}
        />
        <KpiCard
          label="Open Exceptions"
          value={overview.open_exceptions.toLocaleString()}
          accent={overview.open_exceptions > 0 ? 'text-amber-400' : 'text-emerald-400'}
          sub={`${overview.dead_letters} DLQ records`}
        />
        <KpiCard
          label="Ledger Integrity"
          value={overview.ledger_integrity_valid ? 'VERIFIED' : 'VIOLATION'}
          accent={overview.ledger_integrity_valid ? 'text-emerald-400' : 'text-rose-400'}
          sub={`${overview.state_hash.account_count} accounts`}
        />
        <KpiCard
          label="State Hash (SHA-256)"
          value={overview.state_hash.hex.slice(0, 12) + '…'}
          mono
          sub={`${overview.state_hash.journal_count} journals`}
        />
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
          <h3 className="mb-4 text-sm font-semibold text-slate-200">Ingested Payment Volume by Currency</h3>
          <div className="h-64">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={currencyData}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="currency" stroke="#94a3b8" fontSize={12} />
                <YAxis stroke="#94a3b8" fontSize={12} />
                <Tooltip
                  contentStyle={{ backgroundColor: '#080d17', borderColor: '#1e293b', color: '#e2e8f0' }}
                  formatter={(_v, _n, props) =>
                    formatMinor(props.payload.minor, props.payload.currency)
                  }
                />
                <Bar dataKey="major" fill="#10b981" radius={[6, 6, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
          <h3 className="mb-4 text-sm font-semibold text-slate-200">Reconciliation Outcome Distribution</h3>
          <div className="h-64">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={categoryData} layout="vertical" margin={{ left: 24 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis type="number" stroke="#94a3b8" fontSize={12} />
                <YAxis type="category" dataKey="name" stroke="#94a3b8" fontSize={11} width={140} />
                <Tooltip
                  contentStyle={{ backgroundColor: '#080d17', borderColor: '#1e293b', color: '#e2e8f0' }}
                />
                <Bar dataKey="count" radius={[0, 6, 6, 0]}>
                  {categoryData.map((entry) => (
                    <Cell
                      key={entry.raw}
                      fill={entry.raw === 'FULLY_MATCHED' ? '#10b981' : '#f59e0b'}
                    />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
          <div className="mb-3 flex items-center justify-between">
            <h3 className="text-sm font-semibold text-slate-200">Latest Reconciliation Run</h3>
            <span className="font-mono text-xs text-slate-400">
              {overview.latest_reconciliation?.run_id.slice(0, 12) || '—'}
            </span>
          </div>
          {overview.latest_reconciliation ? (
            <div className="space-y-2 text-xs text-slate-300">
              <div className="flex justify-between">
                <span className="text-slate-400">Rule Version</span>
                <span className="font-mono">{overview.latest_reconciliation.rule_version}</span>
              </div>
              <div className="flex justify-between">
                <span className="text-slate-400">Gateway / Bank / Ledger</span>
                <span>
                  {overview.latest_reconciliation.total_gateway_events} /{' '}
                  {overview.latest_reconciliation.total_bank_lines} /{' '}
                  {overview.latest_reconciliation.total_ledger_journals}
                </span>
              </div>
              <div className="flex justify-between">
                <span className="text-slate-400">Matched vs Exceptions</span>
                <span className="text-emerald-400">
                  {overview.latest_reconciliation.matched_count} matched /{' '}
                  <span className="text-amber-400">
                    {overview.latest_reconciliation.exception_count} exceptions
                  </span>
                </span>
              </div>
            </div>
          ) : (
            <p className="text-xs text-slate-400">No reconciliation run yet.</p>
          )}
        </div>

        <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
          <div className="mb-3 flex items-center justify-between">
            <h3 className="text-sm font-semibold text-slate-200">Latest Deterministic Replay</h3>
            {overview.latest_replay?.deterministic ? (
              <span className="inline-flex items-center gap-1 rounded bg-emerald-950 px-2 py-0.5 text-xs text-emerald-300 border border-emerald-800/60">
                <CheckCircle2 className="h-3.5 w-3.5" /> DETERMINISTIC
              </span>
            ) : (
              <span className="inline-flex items-center gap-1 rounded bg-amber-950 px-2 py-0.5 text-xs text-amber-300">
                <AlertTriangle className="h-3.5 w-3.5" /> UNVERIFIED
              </span>
            )}
          </div>
          {overview.latest_replay ? (
            <div className="space-y-2 text-xs text-slate-300">
              <div className="flex justify-between">
                <span className="text-slate-400">Original Hash</span>
                <span className="font-mono text-slate-200">
                  {overview.latest_replay.original_state_hash.hex.slice(0, 20)}…
                </span>
              </div>
              <div className="flex justify-between">
                <span className="text-slate-400">Shadow Replay Hash</span>
                <span className="font-mono text-emerald-300">
                  {overview.latest_replay.replayed_state_hash.hex.slice(0, 20)}…
                </span>
              </div>
              <div className="flex justify-between">
                <span className="text-slate-400">Events Replayed / Duration</span>
                <span>
                  {overview.latest_replay.successful_events} / {overview.latest_replay.duration_ms} ms
                </span>
              </div>
            </div>
          ) : (
            <p className="text-xs text-slate-400">No replay executed yet.</p>
          )}
        </div>
      </div>

      <div className="flex items-center gap-2 text-xs text-slate-500">
        <ShieldCheck className="h-4 w-4 text-emerald-500" />
        <span>All balances stored in checked integer minor units (i64). Zero floating-point arithmetic.</span>
      </div>
    </div>
  );
};

const KpiCard: React.FC<{
  label: string;
  value: string;
  sub: string;
  accent?: string;
  mono?: boolean;
}> = ({ label, value, sub, accent = 'text-slate-100', mono }) => (
  <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-4">
    <div className="text-xs font-medium text-slate-400">{label}</div>
    <div className={`mt-1.5 text-xl font-bold ${accent} ${mono ? 'font-mono text-base' : ''}`}>
      {value}
    </div>
    <div className="mt-1 text-xs text-slate-500">{sub}</div>
  </div>
);
