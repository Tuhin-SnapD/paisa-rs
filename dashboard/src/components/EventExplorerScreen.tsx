import React, { useEffect, useState } from 'react';
import { Search, PlusCircle, ShieldAlert } from 'lucide-react';
import { api, EventsListResponse, formatMinor } from '../api';

export const EventExplorerScreen: React.FC<{ onDataChanged: () => void }> = ({ onDataChanged }) => {
  const [data, setData] = useState<EventsListResponse | null>(null);
  const [query, setQuery] = useState('');
  const [currency, setCurrency] = useState('');
  const [tab, setTab] = useState<'accepted' | 'duplicates' | 'dlq'>('accepted');
  const [statusMsg, setStatusMsg] = useState<string | null>(null);

  const [form, setForm] = useState({
    payment_ref: `PAY-LIVE-${Math.floor(1000 + Math.random() * 9000)}`,
    idempotency_key: `idem-live-${Date.now()}`,
    merchant_id: 'm_acme',
    amount_minor: '12500',
    currency: 'USD',
  });

  const load = async () => {
    const res = await api.getEvents(query, currency);
    setData(res);
  };

  useEffect(() => {
    void load();
  }, [query, currency]);

  const handleIngest = async (e: React.FormEvent) => {
    e.preventDefault();
    setStatusMsg(null);
    try {
      const res = (await api.ingestEvent({
        idempotency_key: form.idempotency_key,
        source_system: 'dashboard_api',
        payment_ref: form.payment_ref,
        merchant_id: form.merchant_id,
        amount_minor: Number(form.amount_minor),
        currency: form.currency,
        status: 'CAPTURED',
        event_type: 'PAYMENT_CAPTURED',
        event_timestamp: Math.floor(Date.now() / 1000),
      })) as { accepted: number; duplicates: number };
      setStatusMsg(
        res.duplicates > 0
          ? `Idempotency guard blocked duplicate key "${form.idempotency_key}" (0 double postings).`
          : `Accepted and atomically posted journal for ${form.payment_ref}.`
      );
      await load();
      onDataChanged();
    } catch (err) {
      setStatusMsg(`Error: ${(err as Error).message}`);
    }
  };

  return (
    <div className="space-y-6">
      <form
        onSubmit={handleIngest}
        className="rounded-xl border border-slate-800 bg-[#0d1526] p-5 space-y-4"
      >
        <div className="flex items-center justify-between">
          <h3 className="text-sm font-semibold text-slate-200 flex items-center gap-2">
            <PlusCircle className="h-4 w-4 text-emerald-400" />
            Ingest Payment Event (Test Atomic Posting & Idempotency)
          </h3>
          <button
            type="button"
            onClick={() =>
              setForm((f) => ({
                ...f,
                payment_ref: `PAY-LIVE-${Math.floor(1000 + Math.random() * 9000)}`,
                idempotency_key: `idem-live-${Date.now()}`,
              }))
            }
            className="text-xs text-emerald-400 hover:underline"
          >
            New Random Key
          </button>
        </div>
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-5">
          <input
            value={form.payment_ref}
            onChange={(e) => setForm({ ...form, payment_ref: e.target.value })}
            placeholder="Payment Ref"
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-xs text-slate-100"
          />
          <input
            value={form.idempotency_key}
            onChange={(e) => setForm({ ...form, idempotency_key: e.target.value })}
            placeholder="Idempotency Key"
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-xs text-slate-100 font-mono"
          />
          <input
            value={form.merchant_id}
            onChange={(e) => setForm({ ...form, merchant_id: e.target.value })}
            placeholder="Merchant ID"
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-xs text-slate-100"
          />
          <input
            type="number"
            value={form.amount_minor}
            onChange={(e) => setForm({ ...form, amount_minor: e.target.value })}
            placeholder="Minor units (e.g. 12500)"
            className="rounded-lg border border-slate-700 bg-[#080d17] px-3 py-2 text-xs text-slate-100 font-mono"
          />
          <div className="flex gap-2">
            <select
              value={form.currency}
              onChange={(e) => setForm({ ...form, currency: e.target.value })}
              className="rounded-lg border border-slate-700 bg-[#080d17] px-2.5 py-2 text-xs text-slate-100"
            >
              <option value="USD">USD</option>
              <option value="INR">INR</option>
              <option value="EUR">EUR</option>
              <option value="GBP">GBP</option>
            </select>
            <button
              type="submit"
              className="flex-1 rounded-lg bg-emerald-600 px-3 py-2 text-xs font-semibold text-white hover:bg-emerald-500 transition"
            >
              Post Event
            </button>
          </div>
        </div>
        {statusMsg && (
          <div className="rounded-lg border border-emerald-800/60 bg-emerald-950/50 px-3 py-2 text-xs text-emerald-200">
            {statusMsg}
          </div>
        )}
      </form>

      <div className="rounded-xl border border-slate-800 bg-[#0d1526] p-5">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div className="flex gap-2">
            <button
              onClick={() => setTab('accepted')}
              className={`rounded-lg px-3 py-1.5 text-xs font-medium ${
                tab === 'accepted' ? 'bg-emerald-600/20 text-emerald-300 border border-emerald-500/40' : 'text-slate-400 hover:text-slate-200'
              }`}
            >
              Accepted ({data?.total ?? 0})
            </button>
            <button
              onClick={() => setTab('duplicates')}
              className={`rounded-lg px-3 py-1.5 text-xs font-medium ${
                tab === 'duplicates' ? 'bg-amber-600/20 text-amber-300 border border-amber-500/40' : 'text-slate-400 hover:text-slate-200'
              }`}
            >
              Duplicate Audit ({data?.duplicates_total ?? 0})
            </button>
            <button
              onClick={() => setTab('dlq')}
              className={`rounded-lg px-3 py-1.5 text-xs font-medium ${
                tab === 'dlq' ? 'bg-rose-600/20 text-rose-300 border border-rose-500/40' : 'text-slate-400 hover:text-slate-200'
              }`}
            >
              Dead-Letter Queue ({data?.dlq_total ?? 0})
            </button>
          </div>
          <div className="flex items-center gap-2">
            <div className="relative">
              <Search className="absolute left-2.5 top-2 h-3.5 w-3.5 text-slate-500" />
              <input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="Search ref, merchant, key..."
                className="rounded-lg border border-slate-700 bg-[#080d17] pl-8 pr-3 py-1.5 text-xs text-slate-100"
              />
            </div>
            <select
              value={currency}
              onChange={(e) => setCurrency(e.target.value)}
              className="rounded-lg border border-slate-700 bg-[#080d17] px-2.5 py-1.5 text-xs text-slate-100"
            >
              <option value="">All Currencies</option>
              <option value="USD">USD</option>
              <option value="INR">INR</option>
              <option value="EUR">EUR</option>
              <option value="GBP">GBP</option>
            </select>
          </div>
        </div>

        {tab === 'accepted' && (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Payment Ref</th>
                  <th className="py-2 pr-3">Merchant</th>
                  <th className="py-2 pr-3">Amount</th>
                  <th className="py-2 pr-3">Source</th>
                  <th className="py-2 pr-3">Type</th>
                  <th className="py-2 pr-3">Idempotency Key</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {(data?.items || []).slice(0, 60).map((ev) => (
                  <tr key={ev.event_id} className="hover:bg-slate-800/30">
                    <td className="py-2 pr-3 font-mono text-emerald-300">{ev.payment_ref}</td>
                    <td className="py-2 pr-3 text-slate-300">{ev.merchant_id}</td>
                    <td className="py-2 pr-3 font-mono text-slate-100">
                      {formatMinor(ev.amount_minor, ev.currency)}
                    </td>
                    <td className="py-2 pr-3 text-slate-400">{ev.source_system}</td>
                    <td className="py-2 pr-3">
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[11px] text-slate-300">
                        {ev.event_type}
                      </span>
                    </td>
                    <td className="py-2 pr-3 font-mono text-slate-400">{ev.idempotency_key}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {tab === 'duplicates' && (
          <div className="space-y-2 text-xs">
            {(data?.duplicate_logs || []).length === 0 ? (
              <p className="text-slate-400 py-4">No duplicate deliveries recorded.</p>
            ) : (
              data?.duplicate_logs.map((d, i) => (
                <div
                  key={i}
                  className="flex items-center justify-between rounded-lg border border-amber-900/40 bg-amber-950/20 px-3 py-2"
                >
                  <div className="font-mono text-amber-300">{d.idempotency_key}</div>
                  <div className="text-slate-400">
                    Original: <span className="font-mono">{d.original_event_id.slice(0, 8)}</span> | Duplicate:{' '}
                    <span className="font-mono">{d.duplicate_event_id.slice(0, 8)}</span>
                  </div>
                </div>
              ))
            )}
          </div>
        )}

        {tab === 'dlq' && (
          <div className="space-y-2 text-xs">
            {(data?.dead_letters || []).length === 0 ? (
              <p className="text-slate-400 py-4">Dead-letter queue is empty.</p>
            ) : (
              data?.dead_letters.map((d, i) => (
                <div
                  key={i}
                  className="rounded-lg border border-rose-900/40 bg-rose-950/20 p-3 space-y-1"
                >
                  <div className="flex items-center gap-2 text-rose-300 font-medium">
                    <ShieldAlert className="h-3.5 w-3.5" /> Line {d.line_number}: {d.reason}
                  </div>
                  <div className="font-mono text-slate-400 truncate">{d.raw_payload}</div>
                </div>
              ))
            )}
          </div>
        )}
      </div>
    </div>
  );
};
