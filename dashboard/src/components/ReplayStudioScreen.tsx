import React, { useEffect, useState } from 'react';
import { History, Play, CheckCircle2, AlertTriangle } from 'lucide-react';
import { api, ReplayReport } from '../api';

export const ReplayStudioScreen: React.FC<{ onDataChanged: () => void }> = ({ onDataChanged }) => {
  const [replays, setReplays] = useState<ReplayReport[]>([]);
  const [checkpointIdx, setCheckpointIdx] = useState<string>('');
  const [label, setLabel] = useState('manual-studio-replay');
  const [running, setRunning] = useState(false);

  const load = async () => {
    const list = await api.getReplays();
    setReplays([...list].reverse());
  };

  useEffect(() => {
    void load();
  }, []);

  const handleRunReplay = async () => {
    setRunning(true);
    try {
      const body: Record<string, unknown> = { source_label: label };
      if (checkpointIdx.trim() !== '') {
        body.checkpoint_index = Number(checkpointIdx);
      }
      await api.runReplay(body);
      await load();
      onDataChanged();
    } finally {
      setRunning(false);
    }
  };

  return (
    <div className="space-y-6">
      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <History className="h-6 w-6 text-emerald-400" />
            <div>
              <h3 className="text-sm font-semibold text-slate-100">Deterministic Shadow-Ledger Replay Studio</h3>
              <p className="text-xs text-slate-400">
                Replays events into a completely isolated shadow ledger and verifies SHA-256 state hash parity.
              </p>
            </div>
          </div>
          <button
            onClick={handleRunReplay}
            disabled={running}
            className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
          >
            <Play className="h-3.5 w-3.5" />
            {running ? 'Replaying...' : 'Run Deterministic Replay'}
          </button>
        </div>

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <input
            value={label}
            onChange={(e) => setLabel(e.target.value)}
            placeholder="Replay label"
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-xs text-slate-100"
          />
          <input
            type="number"
            value={checkpointIdx}
            onChange={(e) => setCheckpointIdx(e.target.value)}
            placeholder="Optional checkpoint recovery offset (e.g. 50)"
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-xs text-slate-100 font-mono"
          />
        </div>
      </div>

      <div className="space-y-4">
        {replays.map((r) => (
          <div key={r.replay_id} className="rounded-xl border border-slate-800 bg-[#0d1526] p-5 space-y-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <div className="text-sm font-semibold text-slate-100">{r.source_label}</div>
                <div className="font-mono text-xs text-slate-400">{r.replay_id}</div>
              </div>
              <div className="flex items-center gap-2">
                {r.deterministic ? (
                  <span className="inline-flex items-center gap-1 rounded bg-emerald-950 px-2.5 py-1 text-xs font-medium text-emerald-300 border border-emerald-800/60">
                    <CheckCircle2 className="h-3.5 w-3.5" /> DETERMINISTIC ({r.duration_ms} ms)
                  </span>
                ) : (
                  <span className="inline-flex items-center gap-1 rounded bg-rose-950 px-2.5 py-1 text-xs font-medium text-rose-300">
                    <AlertTriangle className="h-3.5 w-3.5" /> STATE DIVERGENCE
                  </span>
                )}
              </div>
            </div>

            <div className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-4">
              <div className="rounded-lg bg-[#080d17] p-3">
                <div className="text-slate-400">Total / Success</div>
                <div className="mt-1 font-mono text-sm text-slate-100">
                  {r.total_events} / {r.successful_events}
                </div>
              </div>
              <div className="rounded-lg bg-[#080d17] p-3">
                <div className="text-slate-400">Journals Generated</div>
                <div className="mt-1 font-mono text-sm text-emerald-300">{r.journals_generated}</div>
              </div>
              <div className="rounded-lg bg-[#080d17] p-3">
                <div className="text-slate-400">Duplicates / Failed</div>
                <div className="mt-1 font-mono text-sm text-slate-200">
                  {r.duplicate_events} / {r.failed_events}
                </div>
              </div>
              <div className="rounded-lg bg-[#080d17] p-3">
                <div className="text-slate-400">Invariants</div>
                <div className="mt-1 font-mono text-sm text-emerald-400">
                  {r.invariant_report.valid ? 'VALID' : 'FAILED'}
                </div>
              </div>
            </div>

            <div className="grid grid-cols-1 gap-3 text-xs lg:grid-cols-2">
              <div className="rounded-lg border border-slate-800 bg-[#080d17] p-3">
                <div className="text-slate-400 mb-1">Original Ledger State Hash</div>
                <div className="font-mono text-slate-200 break-all">{r.original_state_hash.hex}</div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-[#080d17] p-3">
                <div className="text-slate-400 mb-1">Shadow Replayed State Hash</div>
                <div className="font-mono text-emerald-300 break-all">{r.replayed_state_hash.hex}</div>
              </div>
            </div>

            {r.checkpoints.length > 0 && (
              <div className="text-xs text-slate-400">
                Checkpoints: {r.checkpoints.map((c) => `#${c.processed_events} (${c.shadow_hash.hex.slice(0, 8)}…)`).join(' → ')}
              </div>
            )}
          </div>
        ))}
      </div>
    </div>
  );
};
