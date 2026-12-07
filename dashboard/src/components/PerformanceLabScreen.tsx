import React, { useEffect, useState } from 'react';
import { Gauge, Play } from 'lucide-react';
import {
  AreaChart,
  Area,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  CartesianGrid,
} from 'recharts';
import { api, MetricsSnapshot } from '../api';

interface BenchSample {
  iter: number;
  latencyMs: number;
}

export const PerformanceLabScreen: React.FC = () => {
  const [metrics, setMetrics] = useState<MetricsSnapshot | null>(null);
  const [samples, setSamples] = useState<BenchSample[]>([]);
  const [target, setTarget] = useState<'health' | 'overview' | 'accounts' | 'reconcile'>('overview');
  const [iterations, setIterations] = useState(25);
  const [running, setRunning] = useState(false);

  const loadMetrics = async () => {
    setMetrics(await api.getMetrics());
  };

  useEffect(() => {
    void loadMetrics();
  }, []);

  const runLiveProbe = async () => {
    setRunning(true);
    const out: BenchSample[] = [];
    try {
      for (let i = 1; i <= iterations; i++) {
        const t0 = performance.now();
        if (target === 'health') await api.getHealth();
        else if (target === 'overview') await api.getOverview();
        else if (target === 'accounts') await api.getAccounts();
        else await api.runReconcile();
        const dt = performance.now() - t0;
        out.push({ iter: i, latencyMs: Number(dt.toFixed(2)) });
      }
      setSamples(out);
      await loadMetrics();
    } finally {
      setRunning(false);
    }
  };

  const sorted = [...samples].map((s) => s.latencyMs).sort((a, b) => a - b);
  const p50 = sorted.length ? sorted[Math.floor(sorted.length * 0.5)] : 0;
  const p95 = sorted.length ? sorted[Math.floor(sorted.length * 0.95)] : 0;
  const max = sorted.length ? sorted[sorted.length - 1] : 0;

  return (
    <div className="space-y-6">
      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <Gauge className="h-6 w-6 text-emerald-400" />
            <div>
              <h3 className="text-sm font-semibold text-slate-100">Live API Latency & Throughput Lab</h3>
              <p className="text-xs text-slate-400">
                Measures real end-to-end round-trip latency against the running Rust Axum server (zero synthetic numbers).
              </p>
            </div>
          </div>
          <button
            onClick={runLiveProbe}
            disabled={running}
            className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
          >
            <Play className="h-3.5 w-3.5" />
            {running ? 'Probing...' : `Run ${iterations} Live Requests`}
          </button>
        </div>

        <div className="flex flex-wrap gap-3 text-xs">
          <select
            value={target}
            onChange={(e) => setTarget(e.target.value as typeof target)}
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-slate-100"
          >
            <option value="overview">GET /v1/overview</option>
            <option value="health">GET /v1/health</option>
            <option value="accounts">GET /v1/ledger/accounts</option>
            <option value="reconcile">POST /v1/reconcile</option>
          </select>
          <select
            value={iterations}
            onChange={(e) => setIterations(Number(e.target.value))}
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-slate-100"
          >
            <option value={10}>10 requests</option>
            <option value={25}>25 requests</option>
            <option value={50}>50 requests</option>
          </select>
        </div>
      </div>

      <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
        <StatCard label="Measured p50" value={`${p50.toFixed(2)} ms`} />
        <StatCard label="Measured p95" value={`${p95.toFixed(2)} ms`} />
        <StatCard label="Measured Max" value={`${max.toFixed(2)} ms`} />
        <StatCard
          label="Server Avg Latency"
          value={`${(metrics?.avg_request_latency_ms ?? 0).toFixed(3)} ms`}
        />
      </div>

      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <h3 className="mb-4 text-sm font-semibold text-slate-200">Request Latency Trace (ms)</h3>
        {samples.length === 0 ? (
          <div className="py-12 text-center text-xs text-slate-400">
            Click "Run Live Requests" above to measure real server latency.
          </div>
        ) : (
          <div className="h-64">
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={samples}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="iter" stroke="#94a3b8" fontSize={12} />
                <YAxis stroke="#94a3b8" fontSize={12} unit="ms" />
                <Tooltip
                  contentStyle={{ backgroundColor: '#080d17', borderColor: '#1e293b', color: '#e2e8f0' }}
                />
                <Area
                  type="monotone"
                  dataKey="latencyMs"
                  stroke="#10b981"
                  fill="#10b981"
                  fillOpacity={0.2}
                />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        )}
      </div>
    </div>
  );
};

const StatCard: React.FC<{ label: string; value: string }> = ({ label, value }) => (
  <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-4">
    <div className="text-xs text-slate-400">{label}</div>
    <div className="mt-1 font-mono text-lg font-bold text-emerald-300">{value}</div>
  </div>
);
