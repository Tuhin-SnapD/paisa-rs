import React, { useEffect, useState } from 'react';
import { Activity, RefreshCw, CheckCircle2 } from 'lucide-react';
import { api, HealthReport, MetricsSnapshot } from '../api';

export const SystemHealthScreen: React.FC = () => {
  const [health, setHealth] = useState<HealthReport | null>(null);
  const [metrics, setMetrics] = useState<MetricsSnapshot | null>(null);
  const [promText, setPromText] = useState<string>('');

  const load = async () => {
    const [h, m, p] = await Promise.all([
      api.getHealth(),
      api.getMetrics(),
      api.getPrometheusMetrics(),
    ]);
    setHealth(h);
    setMetrics(m);
    setPromText(p);
  };

  useEffect(() => {
    void load();
  }, []);

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <div className="flex items-center gap-3">
          <Activity className="h-6 w-6 text-emerald-400" />
          <div>
            <div className="flex items-center gap-2 text-sm font-semibold text-slate-100">
              System Health: <span className="text-emerald-400">{health?.status || '—'}</span>
            </div>
            <div className="text-xs text-slate-400">
              Service {health?.service} v{health?.version} • Uptime {health?.uptime_secs ?? 0}s
            </div>
          </div>
        </div>
        <button
          onClick={load}
          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
        >
          <RefreshCw className="h-3.5 w-3.5" /> Refresh
        </button>
      </div>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        {(health?.components || []).map((c) => (
          <div key={c.name} className="rounded-xl border border-slate-800 bg-[#0d1526] p-4 space-y-1">
            <div className="flex items-center justify-between">
              <span className="font-mono text-xs font-semibold text-slate-200">{c.name}</span>
              <span className="inline-flex items-center gap-1 text-xs text-emerald-400">
                <CheckCircle2 className="h-3.5 w-3.5" /> {c.status}
              </span>
            </div>
            <div className="text-xs text-slate-400">{c.detail}</div>
          </div>
        ))}
      </div>

      {metrics && (
        <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
          <h3 className="mb-3 text-sm font-semibold text-slate-200">Runtime Counters</h3>
          <div className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-5">
            <Counter label="HTTP Requests" value={metrics.http_requests_total} />
            <Counter label="HTTP Errors" value={metrics.http_errors_total} />
            <Counter label="Events Ingested" value={metrics.events_ingested_total} />
            <Counter label="Reconciliations" value={metrics.reconciliation_runs_total} />
            <Counter label="Replays" value={metrics.replay_runs_total} />
          </div>
        </div>
      )}

      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <h3 className="mb-3 text-sm font-semibold text-slate-200">
          Prometheus Metrics Exposition (/v1/metrics/prometheus)
        </h3>
        <pre className="overflow-x-auto rounded-lg border border-slate-800 bg-[#080d17] p-4 font-mono text-xs text-emerald-300">
          {promText || 'Loading Prometheus metrics...'}
        </pre>
      </div>
    </div>
  );
};

const Counter: React.FC<{ label: string; value: number }> = ({ label, value }) => (
  <div className="rounded-lg bg-[#080d17] p-3">
    <div className="text-slate-400">{label}</div>
    <div className="mt-1 font-mono text-base font-semibold text-slate-100">{value}</div>
  </div>
);
