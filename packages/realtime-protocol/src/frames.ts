// Frames (plan step 1.4). Client frames are validated strictly: unknown `type`, unknown fields or wrong types are
// `bad_request`; ANY tenant-looking field is `forbidden` (the tenant comes only from the ticket, S9-F5). Server frames
// are typed here so the gateway and the dashboard agree on their shape. Later steps add frames (resync / resumed in 5,
// status / idle in 6, channels in 7 and 10, goaway in 8).

import type { ErrorCode } from './codes.js';
import { MAX_TYPES_PER_SUB, SUB_ID_PATTERN } from './limits.js';

/** What a subscription projects from a window's aggregate. */
export const METRICS = ['count', 'value_count', 'sum', 'avg', 'min', 'max'] as const;
export type Metric = (typeof METRICS)[number];

/** Channels a client may subscribe to. Step 7 adds "alerts", step 10 "usage". */
export const CHANNELS = ['aggregates'] as const;
export type Channel = (typeof CHANNELS)[number];

/** Field names a client might use to pick a tenant. Never accepted, anywhere in a frame. */
export const TENANT_FIELDS = ['tenant', 'tenant_id', 'tenantId', 'tid'] as const;

/** Event type names: same rule as POST /v1/events (`type`: 1 to 100 characters). */
const TYPE_MAX = 100;

// --- client -> server ---

export interface SubscribeFrame {
  type: 'subscribe';
  id: string;
  channel: Channel;
  metric: Metric;
  window: string;
  types: string[];
  /** At most the server's rate (clamped, step 3). */
  max_hz?: number;
}
export interface UnsubscribeFrame {
  type: 'unsubscribe';
  id: string;
}
export interface PingFrame {
  type: 'ping';
  /** Client time, echoed back in pong (round trip). */
  ts?: number;
}
export type ClientFrame = SubscribeFrame | UnsubscribeFrame | PingFrame;

// --- server -> client ---

export interface HelloFrame {
  type: 'hello';
  protocol: number;
  session: string;
  boot: string;
  /** Gateway instance, for debugging. */
  instance: string;
  heartbeat_ms: number;
  max_hz: number;
  server_time: number;
  limits: { max_subs: number; max_types_per_sub: number; max_frame_bytes: number; client_msg_rate: number };
}
export interface PongFrame {
  type: 'pong';
  ts?: number;
  server_time: number;
}
export interface ErrorFrame {
  type: 'error';
  code: ErrorCode;
  message: string;
  /** The subscription the error is about, when there is one. */
  sub?: string;
}
/** One window of one event type, projected to the subscription's metric. */
export interface WireCell {
  /** `<type>|<window_start>`: the start is the part after the LAST "|". Stable: updates and removes use it. */
  key: string;
  /** event type */
  t: string;
  /** window start, epoch ms (UTC) */
  ws: number;
  /** the metric's value; null when it has no meaning (min / max / avg of a window without values) */
  v: number | null;
  /** final: every partial of the window is final (changes again only by a late update) */
  f: boolean;
}

/** The subscription's current state: every retained window of every type in its filter. First frame of a subscription. */
export interface SnapshotFrame {
  type: 'snapshot';
  sub: string;
  seq: number;
  window: string;
  metric: Metric;
  /** Update frames per second at most for this subscription: max_hz clamped to [0.2, hello.max_hz]; 0 = every change. */
  rate_hz: number;
  data: WireCell[];
  /** The tenant has more types than the gateway keeps for this window spec (GW_MAX_TYPES_PER_TENANT). */
  truncated: boolean;
}

/** Changed cells since the previous frame of the subscription, and keys that fell out of retention. */
export interface UpdateFrame {
  type: 'update';
  sub: string;
  seq: number;
  data: WireCell[];
  /** Cell keys the server no longer keeps: drop them. Absent when empty. */
  remove?: string[];
}

/** SSE only: EventSource has no close code, so a server-side close is this last event, then the stream ends. */
export interface CloseFrame {
  type: 'close';
  code: number;
  reason: string;
}
export type ServerFrame = HelloFrame | PongFrame | ErrorFrame | CloseFrame | SnapshotFrame | UpdateFrame;

// --- validation ---

export type ParseResult = { ok: true; frame: ClientFrame } | { ok: false; code: 'bad_request' | 'forbidden'; message: string; sub?: string };

export interface ParseOptions {
  /** Window specs the server has (1m, 5m_s1m, 1h). */
  windows: readonly string[];
}

const bad = (message: string, sub?: string): ParseResult => ({ ok: false, code: 'bad_request', message, sub });
const isObj = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

/** A tenant field at any depth (a nested `resume: {tenant}` is just as much an attempt). */
function findTenantField(v: unknown, depth = 0): string | null {
  if (depth > 4 || v === null || typeof v !== 'object') return null;
  if (Array.isArray(v)) {
    for (const x of v) {
      const f = findTenantField(x, depth + 1);
      if (f) return f;
    }
    return null;
  }
  for (const [k, x] of Object.entries(v)) {
    if ((TENANT_FIELDS as readonly string[]).includes(k)) return k;
    const f = findTenantField(x, depth + 1);
    if (f) return f;
  }
  return null;
}

function onlyFields(o: Record<string, unknown>, allowed: readonly string[]): string | null {
  for (const k of Object.keys(o)) if (!allowed.includes(k)) return k;
  return null;
}

/** Parse one client frame (text). Never throws. */
export function parseClientFrame(raw: string, opts: ParseOptions): ParseResult {
  let v: unknown;
  try {
    v = JSON.parse(raw);
  } catch {
    return bad('not JSON');
  }
  if (!isObj(v)) return bad('a frame is a JSON object');
  const id = typeof v.id === 'string' && SUB_ID_PATTERN.test(v.id) ? v.id : undefined;
  const tenantField = findTenantField(v);
  if (tenantField) return { ok: false, code: 'forbidden', message: `"${tenantField}" is not allowed: the tenant comes from the ticket`, sub: id };
  switch (v.type) {
    case 'subscribe':
      return parseSubscribe(v, opts);
    case 'unsubscribe': {
      const extra = onlyFields(v, ['type', 'id']);
      if (extra) return bad(`unknown field "${extra}"`, id);
      if (!id) return bad('id must be 1-32 of A-Z a-z 0-9 _ -');
      return { ok: true, frame: { type: 'unsubscribe', id } };
    }
    case 'ping': {
      const extra = onlyFields(v, ['type', 'ts']);
      if (extra) return bad(`unknown field "${extra}"`);
      if (v.ts !== undefined && !(typeof v.ts === 'number' && Number.isFinite(v.ts))) return bad('ts must be a number');
      return { ok: true, frame: v.ts === undefined ? { type: 'ping' } : { type: 'ping', ts: v.ts as number } };
    }
    default:
      return bad(typeof v.type === 'string' ? `unknown frame type "${v.type.slice(0, 32)}"` : 'missing frame type');
  }
}

function parseSubscribe(v: Record<string, unknown>, opts: ParseOptions): ParseResult {
  const id = typeof v.id === 'string' && SUB_ID_PATTERN.test(v.id) ? v.id : undefined;
  const extra = onlyFields(v, ['type', 'id', 'channel', 'metric', 'window', 'types', 'max_hz']);
  if (extra) return bad(`unknown field "${extra}"`, id);
  if (!id) return bad('id must be 1-32 of A-Z a-z 0-9 _ -');
  const channel = v.channel ?? 'aggregates';
  if (!(CHANNELS as readonly unknown[]).includes(channel)) return bad(`channel must be one of ${CHANNELS.join(', ')}`, id);
  if (!(METRICS as readonly unknown[]).includes(v.metric)) return bad(`metric must be one of ${METRICS.join(', ')}`, id);
  if (typeof v.window !== 'string' || !opts.windows.includes(v.window)) return bad(`window must be one of ${opts.windows.join(', ')}`, id);
  if (!Array.isArray(v.types) || v.types.length === 0) return bad('types must be a non-empty array of event types', id);
  if (v.types.length > MAX_TYPES_PER_SUB) return bad(`at most ${MAX_TYPES_PER_SUB} types per subscription`, id);
  for (const t of v.types) {
    if (typeof t !== 'string' || t.length === 0 || t.length > TYPE_MAX) return bad(`every type is a string of 1-${TYPE_MAX} characters`, id);
  }
  const types = [...new Set(v.types as string[])];
  if (types.length !== v.types.length) return bad('types must be unique', id);
  if (v.max_hz !== undefined && !(typeof v.max_hz === 'number' && v.max_hz > 0 && Number.isFinite(v.max_hz))) return bad('max_hz must be a positive number', id);
  const frame: SubscribeFrame = { type: 'subscribe', id, channel: channel as Channel, metric: v.metric as Metric, window: v.window, types };
  if (v.max_hz !== undefined) frame.max_hz = v.max_hz as number;
  return { ok: true, frame };
}
