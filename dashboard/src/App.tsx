import React, { useEffect, useState } from 'react';
import {
  LayoutDashboard,
  Radio,
  BookOpen,
  GitCompare,
  History,
  Gauge,
  Activity,
} from 'lucide-react';
import { api, OverviewResponse } from './api';
import { OverviewScreen } from './components/OverviewScreen';
import { EventExplorerScreen } from './components/EventExplorerScreen';
import { LedgerExplorerScreen } from './components/LedgerExplorerScreen';
import { ReconciliationScreen } from './components/ReconciliationScreen';
import { ReplayStudioScreen } from './components/ReplayStudioScreen';
import { PerformanceLabScreen } from './components/PerformanceLabScreen';
import { SystemHealthScreen } from './components/SystemHealthScreen';

type Screen =
  | 'overview'
  | 'events'
  | 'ledger'
  | 'reconciliation'
  | 'replay'
  | 'performance'
  | 'health';

const NAV_ITEMS: Array<{ id: Screen; label: string; icon: React.FC<{ className?: string }> }> = [
  { id: 'overview', label: 'Overview', icon: LayoutDashboard },
  { id: 'events', label: 'Event Explorer', icon: Radio },
  { id: 'ledger', label: 'Ledger Explorer', icon: BookOpen },
  { id: 'reconciliation', label: 'Reconciliation', icon: GitCompare },
  { id: 'replay', label: 'Replay Studio', icon: History },
  { id: 'performance', label: 'Performance Lab', icon: Gauge },
  { id: 'health', label: 'System Health', icon: Activity },
];

export default function App() {
  const [screen, setScreen] = useState<Screen>('overview');
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [loading, setLoading] = useState(true);

  const refreshOverview = async () => {
    setLoading(true);
    try {
      const ov = await api.getOverview();
      setOverview(ov);
    } catch {
      setOverview(null);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void refreshOverview();
  }, []);

  const handleReseed = async (count: number) => {
    await api.reseedDemo(count);
    await refreshOverview();
  };

  return (
    <div className="min-h-screen bg-[#080d17] text-slate-100 flex flex-col lg:flex-row">
      <aside className="w-full lg:w-64 border-b lg:border-b-0 lg:border-r border-slate-800/80 bg-[#0b1120] p-4 flex flex-col justify-between">
        <div>
          <div className="flex items-center gap-2.5 px-2 py-2 mb-6">
            <div className="h-8 w-8 rounded-lg bg-emerald-500/20 border border-emerald-500/40 flex items-center justify-center font-mono font-bold text-emerald-400">
              ₹
            </div>
            <div>
              <div className="text-sm font-bold tracking-tight text-slate-100">Paisa-rs</div>
              <div className="text-[11px] text-slate-400">Financial Truth Engine</div>
            </div>
          </div>

          <nav className="space-y-1">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active = screen === item.id;
              return (
                <button
                  key={item.id}
                  onClick={() => setScreen(item.id)}
                  className={`w-full flex items-center gap-2.5 rounded-lg px-3 py-2 text-xs font-medium transition ${
                    active
                      ? 'bg-emerald-500/15 text-emerald-300 border border-emerald-500/30'
                      : 'text-slate-400 hover:bg-slate-800/50 hover:text-slate-200'
                  }`}
                >
                  <Icon className="h-4 w-4" />
                  <span>{item.label}</span>
                </button>
              );
            })}
          </nav>
        </div>

        <div className="mt-6 hidden lg:block rounded-lg border border-slate-800 bg-[#080d17] p-3 text-[11px] text-slate-400">
          <div className="font-medium text-slate-300 mb-1">Ledger Guarantee</div>
          <div>Immutable double-entry • SHA-256 deterministic replay • Minor-unit i64 arithmetic</div>
        </div>
      </aside>

      <main className="flex-1 p-5 lg:p-8 overflow-y-auto">
        <header className="mb-6 flex flex-wrap items-center justify-between gap-2">
          <div>
            <h1 className="text-lg font-bold text-slate-100">
              {NAV_ITEMS.find((n) => n.id === screen)?.label}
            </h1>
            <p className="text-xs text-slate-400">
              Paisa-rs Operations Control Plane
            </p>
          </div>
          {overview && (
            <div className="flex items-center gap-2 text-xs">
              <span className="h-2 w-2 rounded-full bg-emerald-400" />
              <span className="text-slate-300">API Connected</span>
            </div>
          )}
        </header>

        {screen === 'overview' && (
          <OverviewScreen
            overview={overview}
            loading={loading}
            onRefresh={refreshOverview}
            onReseed={handleReseed}
          />
        )}
        {screen === 'events' && <EventExplorerScreen onDataChanged={refreshOverview} />}
        {screen === 'ledger' && <LedgerExplorerScreen />}
        {screen === 'reconciliation' && <ReconciliationScreen onDataChanged={refreshOverview} />}
        {screen === 'replay' && <ReplayStudioScreen onDataChanged={refreshOverview} />}
        {screen === 'performance' && <PerformanceLabScreen />}
        {screen === 'health' && <SystemHealthScreen />}
      </main>
    </div>
  );
}
