import { http, HttpResponse } from 'msw';
import { PATH_STATUS, PATH_TICKET } from '@eventpulse/realtime-protocol';
import { dayTotals, markersIn, mockTenantOf, MOCK_TENANT_KEYS } from './demoScript';
import {
  DAY,
  HOUR,
  MAX_POINTS,
  MINUTE,
  RULES,
  TYPES,
  WINDOWS,
  aggregateRow,
  countIn,
  iso,
  transitions,
  type Transition,
  type WindowName,
} from './data';

// MSW request handlers: the HTTP API as docs/api-contract.md describes it, for the component tests (msw/node) and
// for mock mode in the browser (msw/browser). Features add their endpoints' handlers here as they are built.
// Any request without a handler fails a test (onUnhandledRequest: 'error').

/** The key the mock API accepts; any other key gets 401 like the real API. Not a real key. */
export const MOCK_API_KEY = 'mock-key';

const unauthorized = () =>
  HttpResponse.json({ statusCode: 401, error: 'unauthorized', message: 'invalid API key' }, { status: 401 });

const keyOf = (request: Request) => request.headers.get('authorization')?.replace(/^Bearer /, '') ?? null;

const authorized = (request: Request) => {
  const key = keyOf(request);
  // mock mode in the browser accepts any key, so the UI can be tried without one
  if (import.meta.env.MODE === 'mock') return key !== null;
  return key !== null && key in MOCK_TENANT_KEYS;
};

/** the demo tenant a request's key belongs to (src/mocks/demoScript.ts) */
const tenantOf = (request: Request) => mockTenantOf(keyOf(request) ?? '');

/** Paths of the query API, as the endpoints request them (same origin). */
export const API = {
  aggregates: '*/v1/aggregates',
  topTypes: '*/v1/aggregates/top-types',
  types: '*/v1/types',
  rules: '*/v1/rules',
  alertHistory: '*/v1/alerts/history',
  usage: '*/v1/usage',
  events: '*/v1/events',
} as const;

export const handlers = [
  http.post(PATH_TICKET, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const origin = new URL(request.url).origin;
    return HttpResponse.json(
      {
        ticket: `rt1.mock.${tenantOf(request)}`, // tenant-scoped, like the real ticket's claims
        expires_at: new Date(Date.now() + 30_000).toISOString(),
        ws_url: `${origin.replace(/^http/, 'ws')}/v1/realtime/ws`,
        sse_url: `${origin}/v1/realtime/sse`,
        heartbeat_ms: 15_000,
      },
      { status: 201, headers: { 'cache-control': 'no-store' } },
    );
  }),

  http.get(PATH_STATUS, () =>
    HttpResponse.json({
      instance: 'mock-1',
      boot: 'mock',
      ready: true,
      draining: false,
      pipeline: 'live',
      watermark_ms: Date.now() - 1_000,
      last_probe_at: Date.now() - 500,
      connections: 1,
      warmup_done_at: new Date().toISOString(),
      freshness: { p50_s: 0.9, p99_s: 2.4 },
    }),
  ),

  // --- Demo (query API: GET /v1/usage, GET /v1/events for the demo_marker events) ---

  http.get(API.usage, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const q = new URL(request.url).searchParams;
    const now = Date.now();
    const today = Math.floor(now / DAY) * DAY;
    const day = (v: string | null, d: number) =>
      v && /^\d{4}-\d{2}-\d{2}$/.test(v) ? Date.parse(`${v}T00:00:00Z`) : d;
    const from = day(q.get('from'), today - 6 * DAY);
    const to = day(q.get('to'), today);
    if (!Number.isFinite(from) || !Number.isFinite(to) || from > to) return bad('bad range');
    if ((to - from) / DAY >= 35) return bad('at most 35 days');
    const tenant = tenantOf(request);
    const days = [];
    for (let d = from; d <= to; d += DAY) days.push({ date: iso(d).slice(0, 10), ...dayTotals(tenant, d, now) });
    const totals = { accepted: 0, rate_limited: 0, payload_rejected: 0 };
    for (const d of days) {
      totals.accepted += d.accepted;
      totals.rate_limited += d.rate_limited;
      totals.payload_rejected += d.payload_rejected;
    }
    return HttpResponse.json({ from: iso(from).slice(0, 10), to: iso(to).slice(0, 10), days, totals });
  }),

  // raw events: only the demo_marker events exist here (one per phase change of the demo script)
  http.get(API.events, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const q = new URL(request.url).searchParams;
    const from = parseTime(q.get('from'));
    const to = parseTime(q.get('to'));
    if (from === null || to === null || from >= to) return bad('from and to are required, from before to');
    if (to - from > DAY) return bad('at most 24 h');
    const types = typeParams(q);
    const limit = Math.min(1000, Math.max(1, Number(q.get('limit') ?? 100) || 100));
    const events =
      types.length && !types.includes('demo_marker')
        ? []
        : markersIn(from, Math.min(to, Date.now()))
            .slice(0, limit)
            .map((m) => ({
              event_id: `00000000-0000-4000-8000-${String(m.at).padStart(12, '0').slice(-12)}`,
              type: 'demo_marker',
              occurred_at: iso(m.at),
              received_at: iso(m.at + 40),
              schema_version: 1,
              value: null,
              source: 'tools/demo',
              payload: { scenario: 'noisy', phase: m.phase },
            }));
    return HttpResponse.json({
      from: iso(from),
      to: iso(to),
      types,
      events,
      next_cursor: null,
      meta: { tenant: tenantOf(request) },
    });
  }),

  // --- Explore (query API, docs/api-contract.md) ---

  http.get(API.aggregates, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const q = new URL(request.url).searchParams;
    const window = windowParam(q.get('window'));
    if (!window) return bad('window must be 1m, 5m_s1m or 1h');
    const range = rangeParams(q, window);
    if ('error' in range) return range.error;
    const types = typeParams(q);
    if (types.length > 50) return bad('at most 50 types');
    const { slide } = WINDOWS[window];
    const starts: number[] = [];
    for (let ws = range.from; ws < range.to; ws += slide) starts.push(ws);
    const points = starts.length * Math.max(1, types.length);
    if (points > MAX_POINTS) {
      const span = range.to - range.from;
      const fits = (w: WindowName) => (span / WINDOWS[w].slide) * Math.max(1, types.length) <= MAX_POINTS;
      const suggested = (['1h'] as WindowName[]).find((w) => w !== window && fits(w) && span <= WINDOWS[w].maxRangeMs);
      return bad(`too many points: ${points} (windows x types) for window ${window}, at most ${MAX_POINTS}`, {
        reason: 'too_many_points',
        points,
        max_points: MAX_POINTS,
        suggested_window: suggested ?? null,
      });
    }
    const now = Date.now();
    const rows = (types.length ? types : TYPES)
      .filter((t) => TYPES.includes(t))
      .flatMap((t) => starts.filter((ws) => ws < now).map((ws) => aggregateRow(t, ws, window, now)));
    return HttpResponse.json({
      window,
      source: 'processor',
      from: iso(range.from),
      to: iso(range.to),
      requested: range.requested,
      rows,
      meta: { source: 'processor', watermark_ms: now - 10_000, final_only: false, read_rows: rows.length, query_ms: 4 },
    });
  }),

  http.get(API.topTypes, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const q = new URL(request.url).searchParams;
    const range = rangeParams(q, '1m', 90 * DAY);
    if ('error' in range) return range.error;
    const limit = Number(q.get('limit') ?? 10);
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) return bad('limit must be 1-100');
    const types = ranked(range.from, range.to)
      .slice(0, limit)
      .map(({ type, cnt }) => ({ type, cnt }));
    return HttpResponse.json({ source: 'processor', from: iso(range.from), to: iso(range.to), types, meta: {} });
  }),

  http.get(API.types, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const q = new URL(request.url).searchParams;
    const window = windowParam(q.get('window') ?? '1m');
    if (!window) return bad('window must be 1m, 5m_s1m or 1h');
    const range = rangeParams(q, window);
    if ('error' in range) return range.error;
    const last = Math.min(range.to, Date.now()) - WINDOWS[window].slide;
    const lastStart = Math.floor(last / WINDOWS[window].slide) * WINDOWS[window].slide;
    const types = ranked(range.from, range.to).map(({ type, cnt }) => ({
      type,
      cnt,
      last_window_start: iso(lastStart),
    }));
    return HttpResponse.json({ window, from: iso(range.from), to: iso(range.to), types, meta: { truncated: false } });
  }),

  // --- Alerts (query API) ---

  http.get(API.rules, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    return HttpResponse.json({ rules: RULES, meta: { query_ms: 1 } });
  }),

  http.get(API.alertHistory, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const q = new URL(request.url).searchParams;
    const from = parseTime(q.get('from'));
    const to = parseTime(q.get('to'));
    if (from === null || to === null || from >= to) return bad('from and to are required RFC 3339 times, from < to');
    if (to - from > 30 * DAY) return bad('at most 30 days apart');
    const ruleId = q.get('rule_id');
    const limit = Number(q.get('limit') ?? 100);
    if (!Number.isInteger(limit) || limit < 1 || limit > 500) return bad('limit must be 1-500');
    const binding = `${from}|${to}|${ruleId ?? ''}`;
    let offset = 0;
    const cursor = q.get('cursor');
    if (cursor) {
      const c = decodeCursor(cursor);
      if (!c || c.b !== binding) return bad('bad cursor (it belongs to another query)');
      offset = c.o;
    }
    const all = history().filter((t) => {
      const ws = Date.parse(t.window_start);
      return ws >= from && ws < to && (!ruleId || t.rule_id === ruleId);
    });
    const page = all.slice(offset, offset + limit);
    const more = offset + limit < all.length;
    return HttpResponse.json({
      from: iso(from),
      to: iso(to),
      rule_id: ruleId,
      transitions: page,
      next_cursor: more ? encodeCursor({ o: offset + limit, b: binding }) : null,
      meta: { query_ms: 3 },
    });
  }),
];

// --- helpers for the query API handlers ---

const bad = (message: string, extra: Record<string, unknown> = {}) =>
  HttpResponse.json({ statusCode: 400, error: 'bad_request', message, ...extra }, { status: 400 });

/** RFC 3339 with a zone; anything else is null (a time without a zone is a 400 in the real API). */
function parseTime(v: string | null): number | null {
  if (!v || !/(Z|[+-]\d\d:\d\d)$/.test(v)) return null;
  const t = Date.parse(v);
  return Number.isFinite(t) ? t : null;
}

function windowParam(v: string | null): WindowName | null {
  const w = v === '5m' ? '5m_s1m' : v;
  return w === '1m' || w === '5m_s1m' || w === '1h' ? w : null;
}

function typeParams(q: URLSearchParams): string[] {
  return q
    .getAll('type')
    .flatMap((t) => t.split(','))
    .filter(Boolean);
}

/** from / to aligned to the window's slide (from down, to up), with the range limit of that window. */
function rangeParams(q: URLSearchParams, window: WindowName, maxRangeMs = WINDOWS[window].maxRangeMs) {
  const from = parseTime(q.get('from'));
  const to = parseTime(q.get('to'));
  if (from === null || to === null) return { error: bad('from and to must be RFC 3339 times with a zone') };
  if (from >= to) return { error: bad('from must be before to') };
  if (to - from > maxRangeMs) return { error: bad(`range too wide for window ${window}`) };
  const { slide } = WINDOWS[window];
  return {
    from: Math.floor(from / slide) * slide,
    to: Math.ceil(to / slide) * slide,
    requested: { from: iso(from), to: iso(to) },
  };
}

/** Every type with its count in the range, busiest first, then by name. */
function ranked(from: number, to: number) {
  const end = Math.min(to, Math.floor(Date.now() / MINUTE) * MINUTE);
  return TYPES.map((type) => ({ type, cnt: end > from ? countIn(type, from, end - from) : 0 }))
    .filter((t) => t.cnt > 0)
    .sort((a, b) => b.cnt - a.cnt || (a.type < b.type ? -1 : 1));
}

// the real cursor is signed; this one only has to be opaque and bound to its query
const encodeCursor = (c: { o: number; b: string }) => btoa(JSON.stringify(c));
function decodeCursor(v: string): { o: number; b: string } | null {
  try {
    const c = JSON.parse(atob(v)) as { o?: unknown; b?: unknown };
    return typeof c.o === 'number' && typeof c.b === 'string' ? { o: c.o, b: c.b } : null;
  } catch {
    return null;
  }
}

// transitions change only once an hour (the generator works in whole hours)
let historyCache: { hour: number; rows: Transition[] } | null = null;
function history(): Transition[] {
  const hour = Math.floor(Date.now() / HOUR);
  if (historyCache?.hour !== hour) historyCache = { hour, rows: transitions(Date.now()) };
  return historyCache.rows;
}
