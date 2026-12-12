// Request parameters of the query API (S4-F8), validated and normalized. Pure (unit tested).
//
//   time      RFC 3339 WITH a zone (Z or +-hh:mm): an offset is converted to UTC; no zone is ambiguous -> 400.
//             Responses are always UTC "Z".
//   range     half-open [from, to), from < to.
//   align     aggregates: from DOWN and to UP to the window's slide (1m windows start every minute, 1h every hour,
//             the 5-minute sliding window every minute), so the answer covers whole windows; the response says the
//             aligned range. Windows are selected by their START in [from, to).
//   widest    per window spec and for raw (configurable): a dashboard asks for a day of 1m windows, not a year.

import { WINDOW_SPECS, windowSpec } from '@eventpulse/windowing';
import type { WindowSpec } from '@eventpulse/windowing';

export class BadRequest extends Error {
  readonly name = 'BadRequest';
  /** Extra fields of the 400 body (e.g. max_points: reason, suggested_window). */
  constructor(
    message: string,
    readonly extra?: Record<string, unknown>,
  ) {
    super(message);
  }
}

const ZONED = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?(Z|[+-]\d{2}:\d{2})$/i;

export function parseTime(name: string, v: unknown): number {
  if (typeof v !== 'string' || v === '') throw new BadRequest(`${name} is required (RFC 3339 with a time zone, e.g. 2026-11-28T10:00:00Z)`);
  if (!ZONED.test(v)) throw new BadRequest(`${name} must be an RFC 3339 date-time with a time zone (Z or +hh:mm): ${v.slice(0, 40)}`);
  const ms = Date.parse(v);
  if (!Number.isFinite(ms)) throw new BadRequest(`${name} is not a valid date-time: ${v.slice(0, 40)}`);
  return ms;
}

export interface Limits {
  /** Widest [from, to) per window spec name, ms. */
  maxRangeMs: Record<string, number>;
  maxRawRangeMs: number;
  maxRawLimit: number;
  maxTopTypes: number;
  /** Stage 9: (to - from) / slide x types above this is a 400 with suggested_window (QUERY_MAX_POINTS). */
  maxPoints: number;
  /** Stage 9: GET /v1/types at most this many types. */
  maxTypes: number;
  /** Stage 9: GET /v1/alerts/history page size and widest range. */
  maxHistoryLimit: number;
  maxHistoryRangeMs: number;
}

export const DEFAULT_LIMITS: Limits = {
  maxRangeMs: { '1m': 2 * 86_400_000, '5m_s1m': 7 * 86_400_000, '1h': 90 * 86_400_000 },
  maxRawRangeMs: 86_400_000,
  maxRawLimit: 1000,
  maxTopTypes: 100,
  maxPoints: 20_000,
  maxTypes: 1000,
  maxHistoryLimit: 500,
  maxHistoryRangeMs: 30 * 86_400_000,
};

/** Every value of a repeatable query parameter (?type=a&type=b, or ?type=a,b). */
export function list(v: unknown): string[] {
  const raw = v === undefined ? [] : Array.isArray(v) ? v : [v];
  const out = raw.flatMap((x) => String(x).split(',')).map((x) => x.trim()).filter(Boolean);
  for (const t of out) if (t.length > 128) throw new BadRequest('type: at most 128 characters');
  if (out.length > 50) throw new BadRequest('type: at most 50 values');
  return [...new Set(out)].sort();
}

function bool(name: string, v: unknown, def: boolean): boolean {
  if (v === undefined || v === '') return def;
  if (v === 'true' || v === '1') return true;
  if (v === 'false' || v === '0') return false;
  throw new BadRequest(`${name} must be true or false`);
}

function int(name: string, v: unknown, def: number, min: number, max: number): number {
  if (v === undefined || v === '') return def;
  const n = Number(v);
  if (!Number.isInteger(n) || n < min || n > max) throw new BadRequest(`${name} must be an integer in [${min}, ${max}]`);
  return n;
}

export const SOURCES = ['processor', 'mv'] as const;
export type Source = (typeof SOURCES)[number];

function source(v: unknown): Source {
  if (v === undefined || v === '') return 'processor';
  if (!(SOURCES as readonly string[]).includes(String(v))) throw new BadRequest(`source must be one of ${SOURCES.join(', ')}`);
  return v as Source;
}

const alignDown = (t: number, step: number) => Math.floor(t / step) * step;
const alignUp = (t: number, step: number) => Math.ceil(t / step) * step;

export interface AggregatesQuery {
  window: WindowSpec;
  source: Source;
  from: number;
  to: number;
  requested: { from: number; to: number };
  types: string[];
  finalOnly: boolean;
}

export function parseAggregatesQuery(q: Record<string, unknown>, limits: Limits = DEFAULT_LIMITS): AggregatesQuery {
  const name = typeof q.window === 'string' ? q.window : '';
  if (!name) throw new BadRequest(`window is required (${Object.keys(WINDOW_SPECS).join(', ')})`);
  let window: WindowSpec;
  try {
    window = windowSpec(name);
  } catch {
    throw new BadRequest(`window must be one of ${Object.keys(WINDOW_SPECS).join(', ')}`);
  }
  const from = parseTime('from', q.from);
  const to = parseTime('to', q.to);
  if (from >= to) throw new BadRequest('from must be before to (the range is [from, to))');
  const max = limits.maxRangeMs[window.name];
  if (max !== undefined && to - from > max) throw new BadRequest(`range too wide for window ${window.name}: at most ${max / 3_600_000} h`);
  const src = source(q.source);
  const finalOnly = bool('final_only', q.final_only, false);
  if (src === 'mv' && finalOnly) throw new BadRequest('final_only is only known for source=processor (Path A has no notion of final)');
  const types = list(q.type);
  const aligned = { from: alignDown(from, window.slideMs), to: alignUp(to, window.slideMs) };
  checkMaxPoints(window, aligned.from, aligned.to, types.length, limits);
  return { window, source: src, ...aligned, requested: { from, to }, types, finalOnly };
}

/**
 * Stage 9 (S9-F7) max_points: windows in the range x types requested (1 when no type filter: the tenant's type count is
 * not known before the query) above QUERY_MAX_POINTS is a 400, so a time range picker switches to a coarser window
 * instead of the browser receiving a huge array. suggested_window: the finest coarser spec in which the same range
 * fits (points and that spec's widest range), else null (narrow the range or the types).
 */
export function checkMaxPoints(window: WindowSpec, from: number, to: number, types: number, limits: Limits): void {
  const points = (n: WindowSpec) => Math.ceil((alignUp(to, n.slideMs) - alignDown(from, n.slideMs)) / n.slideMs) * Math.max(1, types);
  const p = points(window);
  if (p <= limits.maxPoints) return;
  const coarser = Object.values(WINDOW_SPECS)
    .filter((w) => w.slideMs > window.slideMs)
    .sort((a, b) => a.slideMs - b.slideMs)
    .find((w) => points(w) <= limits.maxPoints && (limits.maxRangeMs[w.name] === undefined || to - from <= limits.maxRangeMs[w.name]));
  throw new BadRequest(`too many points: ${p} (windows x types) for window ${window.name}, at most ${limits.maxPoints}`, {
    reason: 'too_many_points',
    points: p,
    max_points: limits.maxPoints,
    suggested_window: coarser?.name ?? null,
  });
}

export interface TypesQuery {
  window: WindowSpec;
  from: number;
  to: number;
  requested: { from: number; to: number };
  limit: number;
}

/** GET /v1/types: same range rules as /v1/aggregates (window default 1m, its widest range, aligned to its slide). */
export function parseTypesQuery(q: Record<string, unknown>, limits: Limits = DEFAULT_LIMITS): TypesQuery {
  const name = typeof q.window === 'string' && q.window !== '' ? q.window : '1m';
  let window: WindowSpec;
  try {
    window = windowSpec(name);
  } catch {
    throw new BadRequest(`window must be one of ${Object.keys(WINDOW_SPECS).join(', ')}`);
  }
  const from = parseTime('from', q.from);
  const to = parseTime('to', q.to);
  if (from >= to) throw new BadRequest('from must be before to (the range is [from, to))');
  const max = limits.maxRangeMs[window.name];
  if (max !== undefined && to - from > max) throw new BadRequest(`range too wide for window ${window.name}: at most ${max / 3_600_000} h`);
  return { window, from: alignDown(from, window.slideMs), to: alignUp(to, window.slideMs), requested: { from, to }, limit: int('limit', q.limit, 200, 1, limits.maxTypes) };
}

export const ALERT_STATE_NAMES = ['OK', 'PENDING', 'FIRING', 'RESOLVED'] as const;
const RULE_ID = /^r_[0-9A-HJKMNP-TV-Z]{26}$/;

export interface HistoryQuery {
  from: number;
  to: number;
  ruleId?: string;
  limit: number;
  cursor?: string;
}

/**
 * GET /v1/alerts/history: [from, to) on window_start is required (alert_transitions is partitioned by it, S6-F1) and
 * at most 30 days; rule_id optional; limit 1-500 (100); cursor from the previous page.
 */
export function parseHistoryQuery(q: Record<string, unknown>, limits: Limits = DEFAULT_LIMITS): HistoryQuery {
  const from = parseTime('from', q.from);
  const to = parseTime('to', q.to);
  if (from >= to) throw new BadRequest('from must be before to (the range is [from, to))');
  if (to - from > limits.maxHistoryRangeMs) throw new BadRequest(`range too wide for alert history: at most ${limits.maxHistoryRangeMs / 86_400_000} days`);
  const ruleId = typeof q.rule_id === 'string' && q.rule_id !== '' ? q.rule_id : undefined;
  if (ruleId && !RULE_ID.test(ruleId)) throw new BadRequest('rule_id must be a rule id (r_<ulid>)');
  const cursor = typeof q.cursor === 'string' && q.cursor !== '' ? q.cursor : undefined;
  return { from, to, ruleId, limit: int('limit', q.limit, 100, 1, limits.maxHistoryLimit), cursor };
}

export function parseAlertState(v: unknown): string | undefined {
  if (v === undefined || v === '') return undefined;
  if (typeof v !== 'string' || !(ALERT_STATE_NAMES as readonly string[]).includes(v)) throw new BadRequest(`state must be one of ${ALERT_STATE_NAMES.join(', ')}`);
  return v;
}

export interface TopTypesQuery {
  source: Source;
  from: number;
  to: number;
  requested: { from: number; to: number };
  limit: number;
}

/** Top types: minute resolution (the 1m windows), so [from, to) is aligned to the minute. */
export function parseTopTypesQuery(q: Record<string, unknown>, limits: Limits = DEFAULT_LIMITS): TopTypesQuery {
  const from = parseTime('from', q.from);
  const to = parseTime('to', q.to);
  if (from >= to) throw new BadRequest('from must be before to (the range is [from, to))');
  const max = limits.maxRangeMs['1m'];
  if (to - from > max) throw new BadRequest(`range too wide for top-types (1m windows): at most ${max / 3_600_000} h`);
  return { source: source(q.source), from: alignDown(from, 60_000), to: alignUp(to, 60_000), requested: { from, to }, limit: int('limit', q.limit, 10, 1, limits.maxTopTypes) };
}

export interface EventsQuery {
  from: number;
  to: number;
  types: string[];
  limit: number;
  cursor?: string;
}

/** Raw events. No alignment (events, not windows). With a cursor, from / to / type may be omitted (the cursor has them). */
export function parseEventsQuery(q: Record<string, unknown>, limits: Limits = DEFAULT_LIMITS): EventsQuery & { hasRange: boolean } {
  const limit = int('limit', q.limit, 100, 1, limits.maxRawLimit);
  const cursor = typeof q.cursor === 'string' && q.cursor !== '' ? q.cursor : undefined;
  const hasRange = q.from !== undefined || q.to !== undefined;
  if (cursor && !hasRange) return { from: 0, to: 0, types: list(q.type), limit, cursor, hasRange };
  const from = parseTime('from', q.from);
  const to = parseTime('to', q.to);
  if (from >= to) throw new BadRequest('from must be before to (the range is [from, to))');
  if (to - from > limits.maxRawRangeMs) throw new BadRequest(`range too wide for raw events: at most ${limits.maxRawRangeMs / 3_600_000} h`);
  return { from, to, types: list(q.type), limit, cursor, hasRange };
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
export function parseEventId(v: string): string {
  if (!UUID.test(v)) throw new BadRequest('event_id must be a UUID');
  return v.toLowerCase();
}

export const iso = (ms: number) => new Date(ms).toISOString();
/** 'YYYY-MM-DD hh:mm:ss[.sss]' (a ClickHouse UTC column) -> ISO 8601 Z. */
export const isoFromCh = (s: string) => new Date(`${s.replace(' ', 'T')}Z`).toISOString();
/** epoch ms -> 'YYYY-MM-DD hh:mm:ss.sss' (a DateTime64(3) parameter). */
export const chTime = (ms: number) => new Date(ms).toISOString().replace('T', ' ').replace('Z', '');
