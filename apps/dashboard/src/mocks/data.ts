import { MOCK_TYPES, rateAt } from '../realtime/mock';

// The mock tenant's stored data for the HTTP API (Explore, the alert history, rules): deterministic, so the same
// request always gives the same answer (tests, and the cache behaving like the real API's). Generated from the same
// type rates as the mock gateway's live traffic, but separately: the two do not match minute for minute.

export const MINUTE = 60_000;
export const HOUR = 60 * MINUTE;
export const DAY = 24 * HOUR;

export type WindowName = '1m' | '5m_s1m' | '1h';
export const WINDOWS: Record<WindowName, { size: number; slide: number; maxRangeMs: number }> = {
  '1m': { size: MINUTE, slide: MINUTE, maxRangeMs: 2 * DAY },
  '5m_s1m': { size: 5 * MINUTE, slide: MINUTE, maxRangeMs: 7 * DAY },
  '1h': { size: HOUR, slide: HOUR, maxRangeMs: 90 * DAY },
};
export const MAX_POINTS = 20_000;

export const TYPES = Object.keys(MOCK_TYPES);

/** 0..1, stable for its inputs */
function noise(...parts: (string | number)[]): number {
  let h = 2166136261;
  for (const c of parts.join('|')) h = Math.imul(h ^ c.charCodeAt(0), 16777619);
  return ((h >>> 0) % 10_000) / 10_000;
}

const daily = (ms: number) => 1 + 0.35 * Math.sin(((ms / HOUR) % 24) * (Math.PI / 12));

/** events of one type in one minute */
function minuteCount(type: string, ws: number): number {
  return Math.round(rateAt(type, ws) * 60 * daily(ws) * (0.85 + 0.3 * noise(type, ws)));
}

/** events of one type in [ws, ws + size): per minute up to 6 h, then per hour (keeps big ranges cheap) */
export function countIn(type: string, ws: number, size: number): number {
  if (size <= 6 * HOUR) {
    let n = 0;
    for (let m = ws; m < ws + size; m += MINUTE) n += minuteCount(type, m);
    return n;
  }
  let n = 0;
  for (let h = ws; h < ws + size; h += HOUR) {
    n += Math.round(rateAt(type, h) * 3600 * daily(h) * (0.9 + 0.2 * noise(type, h, 'h')));
  }
  return n;
}

/** A typical value per type, for value_cnt / sum / min / max / avg. */
const VALUE_BASE: Record<string, number> = { 'payment.captured': 480, 'checkout.started': 2.1, 'order.placed': 64 };

export function aggregateRow(type: string, ws: number, w: WindowName, now: number) {
  const { size } = WINDOWS[w];
  const cnt = countIn(type, ws, size);
  const base = VALUE_BASE[type];
  const valueCnt = base === undefined ? 0 : Math.round(cnt * 0.92);
  const avg = base === undefined || valueCnt === 0 ? null : base * (0.8 + 0.4 * noise(type, ws, 'v'));
  return {
    type,
    window_start: iso(ws),
    window_end: iso(ws + size),
    cnt,
    value_cnt: valueCnt,
    sum: avg === null ? null : Math.round(avg * valueCnt * 100) / 100,
    min: avg === null ? null : Math.round(avg * 0.2 * 100) / 100,
    max: avg === null ? null : Math.round(avg * 3.1 * 100) / 100,
    avg: avg === null ? null : Math.round(avg * 1000) / 1000,
    is_final: ws + size + 5_000 <= now,
  };
}

export const iso = (ms: number) => new Date(ms).toISOString();

// --- rules and alert history ---

export const RULES = [
  {
    rule_id: 'r_checkout',
    name: 'Checkout errors above 2%',
    description: 'Share of checkouts that end in an error, per minute.',
    enabled: true,
    severity: 'critical',
    event_type: 'checkout.started',
    metric: 'avg',
    window: '1m',
    op: '>',
    threshold: 2,
    clear_value: 1.5,
    for_windows: 2,
    clear_windows: 2,
    version: 3,
    updated_at: '2026-12-01T09:00:00.000Z',
  },
  {
    rule_id: 'r_signup',
    name: 'Sign-ups stopped',
    description: 'No sign-ups for five minutes.',
    enabled: true,
    severity: 'warning',
    event_type: 'user.signed_up',
    metric: 'count',
    window: '5m_s1m',
    op: '<',
    threshold: 1,
    clear_value: 1,
    for_windows: 1,
    clear_windows: 1,
    version: 1,
    updated_at: '2026-11-20T12:00:00.000Z',
  },
  {
    rule_id: 'r_latency',
    name: 'Payments slower than usual',
    description: 'Average capture time per minute, in milliseconds.',
    enabled: true,
    severity: 'warning',
    event_type: 'payment.captured',
    metric: 'avg',
    window: '1m',
    op: '>',
    threshold: 500,
    clear_value: 450,
    for_windows: 3,
    clear_windows: 2,
    version: 2,
    updated_at: '2026-11-25T08:30:00.000Z',
  },
  {
    rule_id: 'r_orders_spike',
    name: 'Orders spike',
    description: 'Orders per minute far above normal.',
    enabled: true,
    severity: 'critical',
    event_type: 'order.placed',
    metric: 'count',
    window: '1m',
    op: '>',
    threshold: 1500,
    clear_value: 1200,
    for_windows: 2,
    clear_windows: 3,
    version: 1,
    updated_at: '2026-12-10T16:00:00.000Z',
  },
] as const;

export interface Transition {
  rule_id: string;
  alert_id: string;
  seq: number;
  transition: 'PENDING' | 'PENDING_CANCELLED' | 'FIRING' | 'RESOLVED';
  window_start: string;
  window_end: string;
  value: number | null;
  threshold: number | null;
  reason: string | null;
  created_at: string;
}

/**
 * Every transition of the last 30 days, newest first (keyset order: window_start, rule_id, alert_id, seq, all
 * descending). An episode per rule every few hours: PENDING, then FIRING and RESOLVED, or PENDING_CANCELLED.
 */
export function transitions(now: number): Transition[] {
  const out: Transition[] = [];
  const end = Math.floor(now / HOUR) * HOUR;
  for (const r of RULES) {
    for (let t = end - 30 * DAY; t < end;) {
      const step = (2 + Math.floor(noise(r.rule_id, t, 'gap') * 6)) * HOUR;
      const ws = t + Math.floor(noise(r.rule_id, t, 'at') * 50) * MINUTE;
      t += step;
      if (ws + 30 * MINUTE > now) continue;
      const alertId = `${r.rule_id}:${iso(ws)}`;
      const breach = r.op === '>' ? r.threshold * (1.1 + noise(r.rule_id, ws) * 0.6) : 0;
      const calm = r.op === '>' ? r.threshold * 0.7 : r.threshold + 3;
      const row = (seq: number, tr: Transition['transition'], at: number, value: number): Transition => ({
        rule_id: r.rule_id,
        alert_id: alertId,
        seq,
        transition: tr,
        window_start: iso(at),
        window_end: iso(at + MINUTE),
        value: Math.round(value * 100) / 100,
        threshold: r.threshold,
        reason: null,
        created_at: iso(at + MINUTE + 2_000),
      });
      out.push(row(1, 'PENDING', ws, breach));
      if (noise(r.rule_id, ws, 'cancel') < 0.3) {
        out.push(row(2, 'PENDING_CANCELLED', ws + MINUTE, calm));
        continue;
      }
      const fireAt = ws + r.for_windows * MINUTE;
      out.push(row(2, 'FIRING', fireAt, breach * 1.05));
      out.push(row(3, 'RESOLVED', fireAt + (5 + Math.floor(noise(r.rule_id, ws, 'len') * 20)) * MINUTE, calm));
    }
  }
  return out.sort(
    (a, b) =>
      cmp(b.window_start, a.window_start) || cmp(b.rule_id, a.rule_id) || cmp(b.alert_id, a.alert_id) || b.seq - a.seq,
  );
}

const cmp = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
