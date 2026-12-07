export type Currency = 'USD' | 'EUR' | 'GBP' | 'INR';

export interface StateHash {
  algorithm: string;
  hex: string;
  journal_count: number;
  account_count: number;
}

export interface MetricsSnapshot {
  events_ingested_total: number;
  events_duplicated_total: number;
  events_dlq_total: number;
  journals_posted_total: number;
  reconciliation_runs_total: number;
  reconciliation_exceptions_open: number;
  replay_runs_total: number;
  http_requests_total: number;
  http_errors_total: number;
  avg_request_latency_ms: number;
  uptime_secs: number;
}

export interface PaymentEvent {
  event_id: string;
  idempotency_key: string;
  source_system: string;
  payment_ref: string;
  merchant_id: string;
  amount_minor: number;
  currency: Currency;
  status: string;
  event_type: string;
  event_timestamp: number;
  received_timestamp: number;
  schema_version: number;
  metadata: Record<string, string>;
}

export interface Account {
  id: string;
  code: string;
  name: string;
  account_type: 'Asset' | 'Liability' | 'Equity' | 'Revenue' | 'Expense';
  parent_id: string | null;
  currency: Currency;
  non_negative: boolean;
  created_at: number;
}

export interface AccountSummary {
  account: Account;
  balance_minor: number;
  debits_minor: number;
  credits_minor: number;
}

export interface JournalEntry {
  account_id: string;
  side: 'Debit' | 'Credit';
  money: { amount_minor: number; currency: Currency };
  memo?: string | null;
}

export interface JournalTransaction {
  id: string;
  idempotency_key: string;
  event_id?: string | null;
  description: string;
  reversal_of?: string | null;
  entries: JournalEntry[];
  created_at: number;
}

export interface ReconciliationDecision {
  payment_ref: string;
  category: string;
  strategy: string;
  confidence_score: number;
  tolerance_used: string;
  rule_version: string;
  gateway_amount_minor?: number | null;
  bank_amount_minor?: number | null;
  ledger_amount_minor?: number | null;
  currency: Currency;
  evidence: string[];
}

export interface ReconciliationException {
  id: string;
  run_id: string;
  payment_ref: string;
  category: string;
  status: 'OPEN' | 'RESOLVED' | 'IGNORED';
  gateway_amount_minor?: number | null;
  bank_amount_minor?: number | null;
  ledger_amount_minor?: number | null;
  currency: Currency;
  strategy: string;
  confidence_score: number;
  evidence: string[];
  resolution_note?: string | null;
  resolved_by?: string | null;
  resolved_at?: number | null;
}

export interface ReconciliationReport {
  run_id: string;
  rule_version: string;
  created_at: number;
  total_gateway_events: number;
  total_bank_lines: number;
  total_ledger_journals: number;
  matched_count: number;
  exception_count: number;
  category_counts: Record<string, number>;
  decisions: ReconciliationDecision[];
  exceptions: ReconciliationException[];
}

export interface ReplayReport {
  replay_id: string;
  source_label: string;
  scope: { type: string; from_ts?: number; to_ts?: number; start?: number; end?: number };
  engine_version: string;
  rule_version: string;
  total_events: number;
  successful_events: number;
  duplicate_events: number;
  failed_events: number;
  journals_generated: number;
  invariant_report: {
    valid: boolean;
    journals_checked: number;
    accounts_checked: number;
    unbalanced_journals: string[];
    balance_mismatches: unknown[];
    negative_violations: unknown[];
    duplicate_idempotency_keys: string[];
  };
  original_state_hash: StateHash;
  replayed_state_hash: StateHash;
  deterministic: boolean;
  diffs: unknown[];
  checkpoints: Array<{
    processed_events: number;
    last_event_id?: string | null;
    shadow_hash: StateHash;
    timestamp: number;
  }>;
  duration_ms: number;
  created_at: number;
}

export interface OverviewResponse {
  dataset_mode: string;
  total_events: number;
  total_journals: number;
  total_bank_lines: number;
  duplicates_prevented: number;
  dead_letters: number;
  open_exceptions: number;
  matched_rate_pct: number;
  ledger_integrity_valid: boolean;
  state_hash: StateHash;
  currency_volumes: Record<string, number>;
  category_breakdown: Record<string, number>;
  latest_reconciliation: ReconciliationReport | null;
  latest_replay: ReplayReport | null;
  metrics: MetricsSnapshot;
}

export interface HealthReport {
  status: string;
  service: string;
  version: string;
  ledger_integrity_valid: boolean;
  uptime_secs: number;
  components: Array<{ name: string; status: string; detail: string }>;
}

export interface EventsListResponse {
  total: number;
  duplicates_total: number;
  dlq_total: number;
  items: PaymentEvent[];
  dead_letters: Array<{ line_number: number; raw_payload: string; reason: string; timestamp: number }>;
  duplicate_logs: Array<{
    idempotency_key: string;
    original_event_id: string;
    duplicate_event_id: string;
    detected_at: number;
  }>;
}

const API_BASE = import.meta.env.VITE_API_BASE || '';

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    headers: { 'Content-Type': 'application/json', ...(init?.headers || {}) },
    ...init,
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`${res.status}: ${text}`);
  }
  return res.json() as Promise<T>;
}

export const api = {
  getOverview: () => request<OverviewResponse>('/v1/overview'),
  getHealth: () => request<HealthReport>('/v1/health'),
  getMetrics: () => request<MetricsSnapshot>('/v1/metrics'),
  getPrometheusMetrics: async () => {
    const res = await fetch(`${API_BASE}/v1/metrics/prometheus`);
    return res.text();
  },
  getEvents: (q = '', currency = '') => {
    const params = new URLSearchParams();
    if (q) params.set('q', q);
    if (currency) params.set('currency', currency);
    params.set('limit', '200');
    return request<EventsListResponse>(`/v1/events?${params.toString()}`);
  },
  ingestEvent: (payload: Record<string, unknown>) =>
    request('/v1/events', { method: 'POST', body: JSON.stringify(payload) }),
  getAccounts: () => request<AccountSummary[]>('/v1/ledger/accounts'),
  getJournals: () => request<JournalTransaction[]>('/v1/ledger/journals'),
  getLedgerIntegrity: () =>
    request<{ integrity: ReplayReport['invariant_report']; state_hash: StateHash }>('/v1/ledger/integrity'),
  getExceptions: (status = '') =>
    request<ReconciliationException[]>(`/v1/exceptions${status ? `?status=${status}` : ''}`),
  runReconcile: (body?: Record<string, unknown>) =>
    request<ReconciliationReport>('/v1/reconcile', {
      method: 'POST',
      body: JSON.stringify(body || {}),
    }),
  resolveException: (id: string, resolved_by: string, note: string, ignore = false) =>
    request<ReconciliationException>(`/v1/exceptions/${id}/resolve`, {
      method: 'POST',
      body: JSON.stringify({ resolved_by, note, ignore }),
    }),
  getReplays: () => request<ReplayReport[]>('/v1/replay'),
  runReplay: (body?: Record<string, unknown>) =>
    request<ReplayReport>('/v1/replay', {
      method: 'POST',
      body: JSON.stringify(body || {}),
    }),
  reseedDemo: (count: number) =>
    request('/v1/demo/seed', { method: 'POST', body: JSON.stringify({ count }) }),
};

export function formatMinor(amountMinor: number | null | undefined, currency: string): string {
  if (amountMinor === null || amountMinor === undefined) return '—';
  const sign = amountMinor < 0 ? '-' : '';
  const abs = Math.abs(amountMinor);
  const major = Math.floor(abs / 100).toLocaleString();
  const minor = String(abs % 100).padStart(2, '0');
  const sym =
    currency === 'USD' ? '$' : currency === 'EUR' ? '€' : currency === 'GBP' ? '£' : '₹';
  return `${sign}${sym}${major}.${minor} ${currency}`;
}
