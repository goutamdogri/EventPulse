// Frames (plan step 1.4). Client frames are validated strictly: unknown `type`, unknown fields or wrong types are
// `bad_request`; ANY tenant-looking field is `forbidden` (the tenant comes only from the ticket, S9-F5). Server frames
// are typed here so the gateway and the dashboard agree on their shape. Later steps add frames (status / idle in 6,
// channels in 7 and 10, goaway in 8).

import type { ErrorCode } from './codes.js';
import { MAX_TYPES_PER_SUB, SUB_ID_PATTERN } from './limits.js';

/** What a subscription projects from a window's aggregate. */
export const METRICS = ['count', 'value_count', 'sum', 'avg', 'min', 'max'] as const;
export type Metric = (typeof METRICS)[number];

/** Channels a client may subscribe to. Step 7 adds "alerts", step 10 "usage". */
export const CHANNELS = ['aggregates', 'alerts', 'usage'] as const;
export type Channel = (typeof CHANNELS)[number];

/**
 * Step 7: synthetic series of an `aggregates` subscription. `__total__`: the sum over every type of the tenant, per
 * window (subscribe to it like a type). `__other__`: in a `top` subscription, the sum of the types outside the top N
 * (additive metrics only). Records of real event types with these names are not kept by the gateway.
 */
export const TOTAL_TYPE = '__total__';
export const OTHER_TYPE = '__other__';
/** `types: ["*"]` = every type of the tenant; only with `top`. */
export const ALL_TYPES = '*';
export const TOP_MAX = 20;
/** Metrics for which `__other__` is a sum of the rest (count, value_count, sum). */
export const ADDITIVE_METRICS: readonly Metric[] = ['count', 'value_count', 'sum'];

/** Field names a client might use to pick a tenant. Never accepted, anywhere in a frame. */
export const TENANT_FIELDS = ['tenant', 'tenant_id', 'tenantId', 'tid'] as const;

/** Event type names: same rule as POST /v1/events (`type`: 1 to 100 characters). */
const TYPE_MAX = 100;

// --- client -> server ---

export interface SubscribeFrame {
  type: 'subscribe';
  id: string;
  channel: Channel;
  /** aggregates only; an `alerts` or `usage` subscription is normalized to metric "count", window "", types []. */
  metric: Metric;
  window: string;
  types: string[];
  /** Step 7, aggregates only, with types ["*"]: the N (1-20) types with the highest value, plus `__other__`. */
  top?: number;
  /** At most the server's rate (clamped, step 3). */
  max_hz?: number;
  /** Step 5: continue a subscription of an earlier connection instead of starting from a snapshot. */
  resume?: ResumeRequest;
}
export interface ResumeRequest {
  /** `hello.session` of the earlier connection. */
  session: string;
  /** `hello.boot` of the earlier connection: resume only works on the same gateway process. */
  boot: string;
  /** The last `seq` the client applied for this subscription. */
  seq: number;
}
/** Ask for a fresh snapshot of one subscription (the client saw a gap in `seq`). */
export interface ResyncRequestFrame {
  type: 'resync';
  sub: string;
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
export type ClientFrame = SubscribeFrame | UnsubscribeFrame | PingFrame | ResyncRequestFrame;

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
  /** data timestamp, epoch ms: the newest emitted_at of the processor partials behind this cell (step 6). Data age = now - dts */
  dts: number;
}

/** The subscription's current state: every retained window of every type in its filter. First frame of a subscription. */
export interface SnapshotFrame {
  type: 'snapshot';
  sub: string;
  seq: number;
  /** gateway send time, epoch ms */
  ts: number;
  window: string;
  metric: Metric;
  /** Update frames per second at most for this subscription: max_hz clamped to [0.2, hello.max_hz]; 0 = every change. */
  rate_hz: number;
  data: WireCell[];
  /** The tenant has more types than the gateway keeps for this window spec (GW_MAX_TYPES_PER_TENANT). */
  truncated: boolean;
  /** Why this snapshot (absent for the first one of a plain subscribe): see SnapshotReason. */
  reason?: SnapshotReason;
  /** Present (false) when the subscribe asked to resume and it could not be honored; `reason` says why. */
  resumed?: false;
  /** Step 7, `top` subscriptions: the top types, highest first (data has their cells and `__other__`). */
  top?: string[];
}

/**
 * Step 7: one rule's current alert state (the rule engine's last committed transition, alerts.changed). `key` is the
 * rule id: updates replace by it, `remove` drops it (the rule was deleted).
 */
export interface WireAlert {
  key: string;
  rule_id: string;
  rule_name: string;
  alert_id: string;
  /** transition number within the episode (PENDING 1, FIRING 2, RESOLVED 3) */
  seq: number;
  transition: 'PENDING' | 'PENDING_CANCELLED' | 'FIRING' | 'RESOLVED';
  /** OK: the pending alert was cancelled (drop it from an "active" list) */
  state: 'PENDING' | 'FIRING' | 'RESOLVED' | 'OK';
  window_start: number;
  window_end: number;
  value: number | null;
  threshold: number | null;
  /** rule_disabled | rule_changed: not caused by a window */
  reason: string | null;
  severity: string;
  /** when the rule engine committed the transition, epoch ms */
  occurred_at: number;
}

/** Step 7: snapshot of an `alerts` subscription: PENDING and FIRING alerts, and RESOLVED ones of the last `recent_ms`. */
export interface AlertsSnapshotFrame {
  type: 'snapshot';
  sub: string;
  seq: number;
  ts: number;
  channel: 'alerts';
  rate_hz: number;
  recent_ms: number;
  data: WireAlert[];
  reason?: SnapshotReason;
  resumed?: false;
}

/** Step 7: alert changes since the last frame, latest per rule; `remove` = rule ids of deleted rules. */
export interface AlertsUpdateFrame {
  type: 'update';
  sub: string;
  seq: number;
  ts: number;
  data: WireAlert[];
  remove?: string[];
}

/**
 * Step 10: one second of the tenant's ingest (ingest-api's usage counters, read by the gateway once per second). `key`
 * is the second's start (epoch ms, as a string): updates add seconds, `remove` drops the ones older than the window.
 * null counts: the gateway could not read them for that second (Redis down, or the first second after it), never 0.
 */
export interface WireUsage {
  key: string;
  /** start of the second, epoch ms */
  ts: number;
  /** events accepted (202) */
  accepted: number | null;
  /** events refused by the tenant's rate limit (429) */
  rate_limited: number | null;
  /** events refused for their payload (400/413) */
  payload_rejected: number | null;
}

/** Step 10: snapshot of a `usage` subscription: the last `window_s` seconds, oldest first. */
export interface UsageSnapshotFrame {
  type: 'snapshot';
  sub: string;
  seq: number;
  ts: number;
  channel: 'usage';
  rate_hz: number;
  window_s: number;
  data: WireUsage[];
  reason?: SnapshotReason;
  resumed?: false;
}

/** Step 10: new seconds since the last frame; `remove` = keys of seconds that left the window. */
export interface UsageUpdateFrame {
  type: 'update';
  sub: string;
  seq: number;
  ts: number;
  data: WireUsage[];
  remove?: string[];
}

/**
 * client: answer to a client `resync`. overflow: the server dropped what a paused or detached subscription missed.
 * other_instance: resume asked of another gateway process (boot differs). expired: the earlier session is gone (TTL,
 * memory cap). gap_too_old: the frames after the client's seq are no longer kept. tenant_mismatch: the earlier
 * session belongs to another tenant. spec_changed: the subscribe differs from the earlier one (window, metric, types).
 */
export const SNAPSHOT_REASONS = ['client', 'overflow', 'other_instance', 'expired', 'gap_too_old', 'tenant_mismatch', 'spec_changed'] as const;
export type SnapshotReason = (typeof SNAPSHOT_REASONS)[number];

/** Server-initiated: the client's state is no longer a correct base. A snapshot with the next seq follows at once. */
export interface ResyncFrame {
  type: 'resync';
  sub: string;
  seq: number;
  ts: number;
  reason: SnapshotReason;
}

/**
 * A resume was honored. Control frame without its own seq: the frames that follow are the ones the client missed,
 * from seq `from + 1` on, exactly as they were first sent, then (if anything else changed meanwhile) one update.
 */
export interface ResumedFrame {
  type: 'resumed';
  sub: string;
  from: number;
}

/** Changed cells since the previous frame of the subscription, and keys that fell out of retention. */
export interface UpdateFrame {
  type: 'update';
  sub: string;
  seq: number;
  /** gateway send time, epoch ms (clock offset estimate; a replayed frame keeps its first send time) */
  ts: number;
  data: WireCell[];
  /** Cell keys the server no longer keeps: drop them. Absent when empty. */
  remove?: string[];
  /** Step 7, `top` subscriptions: the top N changed. `top` is the new list; data has every cell of the types that
   *  entered and all `__other__` cells, remove has the cells of the types that left. */
  top_changed?: true;
  top?: string[];
}

/** SSE only: EventSource has no close code, so a server-side close is this last event, then the stream ends. */
export interface CloseFrame {
  type: 'close';
  code: number;
  reason: string;
}
/** Pipeline state as the gateway sees it (step 6), see docs/realtime-protocol.md §9. */
export const PIPELINE_STATES = ['live', 'stalled', 'lagging', 'unknown'] as const;
export type PipelineState = (typeof PIPELINE_STATES)[number];

/**
 * Connection-level (no `sub`): on connect, on every change of `pipeline` or `gateway.draining`, and every
 * GW_STATUS_INTERVAL_MS (5 s).
 */
export interface StatusFrame {
  type: 'status';
  ts: number;
  server_time: number;
  pipeline: PipelineState;
  /** min over aggregates.out source partitions of the newest stamped watermark; null when none seen */
  watermark_ms: number | null;
  /** emitted_at of the newest pipeline probe aggregate; null when none seen since start */
  last_probe_at: number | null;
  /** newest emitted_at of any tenant's aggregate (not only yours); null when none seen */
  last_record_at: number | null;
  gateway: { instance: string; draining: boolean };
  /** end-to-end freshness from the query-api prober (processor path), seconds; null when not known right now */
  freshness: { p50_s: number | null; p99_s: number | null } | null;
}

/** Once per quiet period: no cell of the subscription changed for GW_SUB_IDLE_MS while the pipeline was live. */
export interface IdleFrame {
  type: 'idle';
  sub: string;
  /** when the subscription's last data frame (snapshot or update) was sent */
  since: number;
  ts: number;
}

/**
 * Step 8: this instance is draining (SIGTERM). Connection-level, no seq. The server closes the connection with 1012
 * (WS; SSE: a `close` event, then the stream ends) about `reconnect_after_ms` after this frame; each connection gets
 * its own moment in the drain window, so reconnects arrive as a ramp. The client reconnects (with resume) no sooner
 * than that, plus its own jitter; through the edge it lands on another instance.
 */
export interface GoawayFrame {
  type: 'goaway';
  reconnect_after_ms: number;
  ts: number;
}

export type ServerFrame =
  | HelloFrame
  | PongFrame
  | ErrorFrame
  | CloseFrame
  | SnapshotFrame
  | UpdateFrame
  | AlertsSnapshotFrame
  | AlertsUpdateFrame
  | UsageSnapshotFrame
  | UsageUpdateFrame
  | ResyncFrame
  | ResumedFrame
  | StatusFrame
  | IdleFrame
  | GoawayFrame;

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
    case 'resync': {
      const extra = onlyFields(v, ['type', 'sub']);
      const sub = typeof v.sub === 'string' && SUB_ID_PATTERN.test(v.sub) ? v.sub : undefined;
      if (extra) return bad(`unknown field "${extra}"`, sub);
      if (!sub) return bad('sub must be 1-32 of A-Z a-z 0-9 _ -');
      return { ok: true, frame: { type: 'resync', sub } };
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
  const extra = onlyFields(v, ['type', 'id', 'channel', 'metric', 'window', 'types', 'top', 'max_hz', 'resume']);
  if (extra) return bad(`unknown field "${extra}"`, id);
  if (!id) return bad('id must be 1-32 of A-Z a-z 0-9 _ -');
  const channel = v.channel ?? 'aggregates';
  if (!(CHANNELS as readonly unknown[]).includes(channel)) return bad(`channel must be one of ${CHANNELS.join(', ')}`, id);
  if (v.max_hz !== undefined && !(typeof v.max_hz === 'number' && v.max_hz > 0 && Number.isFinite(v.max_hz))) return bad('max_hz must be a positive number', id);
  let frame: SubscribeFrame;
  if (channel === 'alerts' || channel === 'usage') {
    // Step 7 alerts / step 10 usage: everything of the session's tenant; nothing to choose but the rate.
    const f = ['metric', 'window', 'types', 'top'].find((k) => v[k] !== undefined);
    if (f) return bad(`"${f}" is not used by the ${channel} channel`, id);
    frame = { type: 'subscribe', id, channel, metric: 'count', window: '', types: [] };
  } else {
    if (!(METRICS as readonly unknown[]).includes(v.metric)) return bad(`metric must be one of ${METRICS.join(', ')}`, id);
    if (typeof v.window !== 'string' || !opts.windows.includes(v.window)) return bad(`window must be one of ${opts.windows.join(', ')}`, id);
    if (!Array.isArray(v.types) || v.types.length === 0) return bad('types must be a non-empty array of event types', id);
    if (v.types.length > MAX_TYPES_PER_SUB) return bad(`at most ${MAX_TYPES_PER_SUB} types per subscription`, id);
    for (const t of v.types) {
      if (typeof t !== 'string' || t.length === 0 || t.length > TYPE_MAX) return bad(`every type is a string of 1-${TYPE_MAX} characters`, id);
    }
    const types = [...new Set(v.types as string[])];
    if (types.length !== v.types.length) return bad('types must be unique', id);
    const all = types.includes(ALL_TYPES);
    if (all && types.length > 1) return bad('"*" is the only type of a top subscription', id);
    if (types.includes(OTHER_TYPE)) return bad(`"${OTHER_TYPE}" comes only with top`, id);
    if (v.top !== undefined && !(Number.isInteger(v.top) && (v.top as number) >= 1 && (v.top as number) <= TOP_MAX)) return bad(`top must be an integer in [1, ${TOP_MAX}]`, id);
    if (all !== (v.top !== undefined)) return bad('top goes with types ["*"], and "*" with top', id);
    frame = { type: 'subscribe', id, channel: 'aggregates', metric: v.metric as Metric, window: v.window, types };
    if (v.top !== undefined) frame.top = v.top as number;
  }
  if (v.max_hz !== undefined) frame.max_hz = v.max_hz as number;
  if (v.resume !== undefined) {
    const r = parseResume(v.resume);
    if (!r) return bad('resume must be {"session": hello.session, "boot": hello.boot, "seq": last applied seq}', id);
    frame.resume = r;
  }
  return { ok: true, frame };
}

const TOKEN = /^[A-Za-z0-9_-]{1,64}$/;

export function parseResume(v: unknown): ResumeRequest | null {
  if (!isObj(v) || onlyFields(v, ['session', 'boot', 'seq'])) return null;
  if (typeof v.session !== 'string' || !TOKEN.test(v.session)) return null;
  if (typeof v.boot !== 'string' || !TOKEN.test(v.boot)) return null;
  if (typeof v.seq !== 'number' || !Number.isSafeInteger(v.seq) || v.seq < 0) return null;
  return { session: v.session, boot: v.boot, seq: v.seq };
}
