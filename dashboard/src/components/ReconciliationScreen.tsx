import React, { useEffect, useState } from 'react';
import { GitCompare, Play, CheckCircle2 } from 'lucide-react';
import { api, formatMinor, ReconciliationException, ReconciliationReport } from '../api';

export const ReconciliationScreen: React.FC<{ onDataChanged: () => void }> = ({ onDataChanged }) => {
  const [exceptions, setExceptions] = useState<ReconciliationException[]>([]);
  const [latestRun, setLatestRun] = useState<ReconciliationReport | null>(null);
  const [filter, setFilter] = useState<string>('OPEN');
  const [resolvingId, setResolvingId] = useState<string | null>(null);
  const [note, setNote] = useState('Verified with settlement bank statement');
  const [resolvedBy, setResolvedBy] = useState('ops@paisa.local');
  const [running, setRunning] = useState(false);

  const load = async () => {
    const [exc, ov] = await Promise.all([api.getExceptions(filter), api.getOverview()]);
    setExceptions(exc);
    setLatestRun(ov.latest_reconciliation);
  };

  useEffect(() => {
    void load();
  }, [filter]);

  const handleRunReconcile = async () => {
    setRunning(true);
    try {
      const rep = await api.runReconcile();
      setLatestRun(rep);
      await load();
      onDataChanged();
    } finally {
      setRunning(false);
    }
  };

  const handleResolve = async (id: string, ignore: boolean) => {
    await api.resolveException(id, resolvedBy, note, ignore);
    setResolvingId(null);
    await load();
    onDataChanged();
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4 rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <div className="flex items-center gap-3">
          <GitCompare className="h-6 w-6 text-emerald-400" />
          <div>
            <h3 className="text-sm font-semibold text-slate-100">Three-Way Reconciliation Workbench</h3>
            <p className="text-xs text-slate-400">
              Compares Gateway Events × Bank Settlement Lines × Posted Ledger Journals.
            </p>
          </div>
        </div>
        <button
          onClick={handleRunReconcile}
          disabled={running}
          className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
        >
          <Play className="h-3.5 w-3.5" />
          {running ? 'Reconciling...' : 'Run 3-Way Reconciliation'}
        </button>
      </div>

      {latestRun && (
        <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
          <Stat label="Gateway Events" value={latestRun.total_gateway_events} />
          <Stat label="Bank Lines" value={latestRun.total_bank_lines} />
          <Stat label="Fully Matched" value={latestRun.matched_count} accent="text-emerald-400" />
          <Stat label="Discrepancies" value={latestRun.exception_count} accent="text-amber-400" />
        </div>
      )}

      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <h3 className="text-sm font-semibold text-slate-200">
            Exception Queue ({exceptions.length})
          </h3>
          <div className="flex gap-2">
            {['OPEN', 'RESOLVED', 'IGNORED', ''].map((st) => (
              <button
                key={st || 'ALL'}
                onClick={() => setFilter(st)}
                className={`rounded-lg px-3 py-1 text-xs font-medium ${
                  filter === st
                    ? 'bg-emerald-600/20 text-emerald-300 border border-emerald-500/40'
                    : 'text-slate-400 hover:text-slate-200'
                }`}
              >
                {st || 'ALL'}
              </button>
            ))}
          </div>
        </div>

        <div className="space-y-3">
          {exceptions.length === 0 ? (
            <div className="py-8 text-center text-xs text-slate-400">
              No exceptions matching filter "{filter || 'ALL'}".
            </div>
          ) : (
            exceptions.map((exc) => (
              <div key={exc.id} className="rounded-lg border border-slate-800 bg-[#080d17] p-4 space-y-2">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <span className="font-mono text-xs font-semibold text-emerald-300">
                      {exc.payment_ref}
                    </span>
                    <span className="rounded bg-amber-950/60 border border-amber-800/50 px-2 py-0.5 text-[11px] text-amber-300">
                      {exc.category}
                    </span>
                    <span
                      className={`rounded px-2 py-0.5 text-[11px] ${
                        exc.status === 'OPEN'
                          ? 'bg-rose-950/60 text-rose-300'
                          : 'bg-emerald-950/60 text-emerald-300'
                      }`}
                    >
                      {exc.status}
                    </span>
                  </div>
                  {exc.status === 'OPEN' && (
                    <button
                      onClick={() => setResolvingId(resolvingId === exc.id ? null : exc.id)}
                      className="rounded border border-emerald-700/60 bg-emerald-950/40 px-2.5 py-1 text-xs text-emerald-300 hover:bg-emerald-900/40"
                    >
                      Resolve / Audit
                    </button>
                  )}
                </div>

                <div className="grid grid-cols-1 gap-2 text-xs text-slate-300 sm:grid-cols-3">
                  <div>Gateway: {formatMinor(exc.gateway_amount_minor, exc.currency)}</div>
                  <div>Bank: {formatMinor(exc.bank_amount_minor, exc.currency)}</div>
                  <div>Ledger: {formatMinor(exc.ledger_amount_minor, exc.currency)}</div>
                </div>

                <div className="text-xs text-slate-400">
                  {exc.evidence.join(' • ')} (confidence {(exc.confidence_score * 100).toFixed(0)}%)
                </div>

                {exc.resolution_note && (
                  <div className="flex items-center gap-1.5 text-xs text-emerald-300">
                    <CheckCircle2 className="h-3.5 w-3.5" />
                    Resolved by {exc.resolved_by}: {exc.resolution_note}
                  </div>
                )}

                {resolvingId === exc.id && (
                  <div className="mt-2 flex flex-wrap gap-2 border-t border-slate-800 pt-3">
                    <input
                      value={resolvedBy}
                      onChange={(e) => setResolvedBy(e.target.value)}
                      placeholder="Reviewer email"
                      className="rounded border border-slate-700 bg-[#0d1526] px-2.5 py-1.5 text-xs text-slate-100"
                    />
                    <input
                      value={note}
                      onChange={(e) => setNote(e.target.value)}
                      placeholder="Audit resolution note"
                      className="flex-1 rounded border border-slate-700 bg-[#0d1526] px-2.5 py-1.5 text-xs text-slate-100"
                    />
                    <button
                      onClick={() => handleResolve(exc.id, false)}
                      className="rounded bg-emerald-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-emerald-500"
                    >
                      Mark Resolved
                    </button>
                    <button
                      onClick={() => handleResolve(exc.id, true)}
                      className="rounded bg-slate-700 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-600"
                    >
                      Ignore
                    </button>
                  </div>
                )}
              </div>
            ))
          )}
        </div>
      </div>
    </div>
  );
};

const Stat: React.FC<{ label: string; value: number; accent?: string }> = ({
  label,
  value,
  accent = 'text-slate-100',
}) => (
  <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-4">
    <div className="text-xs text-slate-400">{label}</div>
    <div className={`mt-1 text-xl font-bold ${accent}`}>{value.toLocaleString()}</div>
  </div>
);
