import {
  OTHER_TYPE,
  PROTOCOL_VERSION,
  TOTAL_TYPE,
  ADDITIVE_METRICS,
  CloseCode,
  parseClientFrame,
  type ClientFrame,
  type Metric,
  type PipelineState,
  type ServerFrame,
  type SnapshotReason,
  type StatusFrame,
  type SubscribeFrame,
  type WireAlert,
  type WireCell,
  type WireUsage,
} from '@eventpulse/realtime-protocol';
import type { Timers } from './connection';
import { scriptedSecond } from '../mocks/demoScript';
import type { OpenRequest, OutgoingFrame, Transport, TransportCallbacks } from './transport';

// A gateway that runs in the page (dashboard plan step 1.1): `make dashboard-mock` shows the whole UI with no backend,
// and the connection tests use it as their harness. Every frame is typed by the protocol package, so a protocol change
// breaks this file's typecheck; client frames go through the gateway's own parser (parseClientFrame).
//
// It keeps the gateway's rules where the client can see them: seq per subscription, resume within the same boot
// (session kept 30 s after a close, last 64 frames per subscription), `resync_limited` within 2 s, status every 5 s,
// `idle` once per quiet period, `goaway` then 1012 on a restart. Synthetic traffic: five event types at steady rates.
//
// Faults (?mock=stall,flood or the debug view's buttons):
//   stall    pipeline stalled: status says so, data stops
//   lag      pipeline lagging: status says so, data keeps coming (late)
//   unknown  pipeline unknown: no probe seen (status says so)
//   idle     the tenant sends nothing: data stops, the pipeline stays live, subscriptions get `idle`
//   late     data stops but the pipeline says live and no `idle` comes: the client shows the data as stale
//   silent   the gateway sends nothing at all (no status, no pong) on an open connection: the client goes offline
//   flood    ten times the traffic; frames stay at rate_hz (conflation), and usage shows rate-limited events
//   drop   one update of every subscription skips a seq (the client sees a gap and resyncs)
//   kill   the gateway restarts: goaway, close 1012, a new boot (a resume answers other_instance)
//   slow   close 4009 (the session is kept: the reconnect resumes)

export const MOCK_TOGGLES = ['stall', 'lag', 'unknown', 'idle', 'late', 'silent', 'flood'] as const;
export const MOCK_ACTIONS = ['drop', 'kill', 'slow'] as const;
export type MockToggle = (typeof MOCK_TOGGLES)[number];
export type MockAction = (typeof MOCK_ACTIONS)[number];

/** events per second per type (before drift) */
export const MOCK_TYPES: Record<string, number> = {
  'checkout.started': 18,
  'order.placed': 11,
  'payment.captured': 10,
  'search.performed': 46,
  'user.signed_up': 2.5,
  'product.viewed': 30,
  'cart.item_added': 14,
  'session.started': 9,
  'email.opened': 6,
  'coupon.applied': 5,
  'review.posted': 2.2,
  'refund.requested': 1.2,
};

/**
 * Slow drift, so the ranking changes on its own: email / coupon / user.signed_up trade places around rank 8 (the
 * edge of `top: 8`) every few minutes, and order / payment swap now and then.
 */
const DRIFT: Record<string, { amp: number; periodMin: number; phase: number }> = {
  'email.opened': { amp: 0.45, periodMin: 7, phase: 0 },
  'coupon.applied': { amp: 0.6, periodMin: 7, phase: Math.PI },
  'user.signed_up': { amp: 0.5, periodMin: 11, phase: Math.PI / 2 },
  'order.placed': { amp: 0.15, periodMin: 9, phase: 0 },
  'payment.captured': { amp: 0.15, periodMin: 9, phase: Math.PI },
};

export function rateAt(t: string, ms: number): number {
  const d = DRIFT[t];
  const base = MOCK_TYPES[t] ?? 0;
  return d ? base * (1 + d.amp * Math.sin((2 * Math.PI * ms) / (d.periodMin * 60_000) + d.phase)) : base;
}

const MINUTE = 60_000;
const WINDOWS: Record<string, { size: number; step: number; retain: number }> = {
  '1m': { size: MINUTE, step: MINUTE, retain: 60 },
  '5m_s1m': { size: 5 * MINUTE, step: MINUTE, retain: 60 },
  '1h': { size: 60 * MINUTE, step: 60 * MINUTE, retain: 24 },
};
/** GW_USAGE_WINDOW_S */
const USAGE_WINDOW_S = 120;
const RESUME_TTL_MS = 30_000;
const RESUME_FRAMES = 64;
const RESYNC_MIN_MS = 2_000;
const RECENT_ALERTS_MS = 3_600_000;
/** events per second per tenant above which ingest answers 429 (the flood shows rate limiting) */
const QUOTA_PER_S = 200;

export interface MockGatewayOptions {
  now?: () => number;
  timers?: Timers;
  random?: () => number;
  heartbeatMs?: number;
  maxHz?: number;
  statusIntervalMs?: number;
  /** quiet this long while live: `idle` (the gateway's GW_SUB_IDLE_MS) */
  idleMs?: number;
  /** ingest tick; traffic is added this often */
  tickMs?: number;
  toggles?: MockToggle[];
}

interface SubState {
  spec: SubscribeFrame;
  seq: number;
  timer?: unknown;
  /** what the client has: cell / alert / second key -> value fingerprint */
  sent: Map<string, string>;
  ring: ServerFrame[];
  lastDataAt: number;
  idleSent: boolean;
  dropNext: boolean;
  lastResyncAt: number;
  top?: string[];
}

interface Session {
  id: string;
  tenantKey: string;
  subs: Map<string, SubState>;
  detachedAt?: number;
}

const prng = (seed: number) => () => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};

export class MockGateway {
  boot: string;
  readonly instance = 'mock-1';
  readonly toggles = new Set<MockToggle>();
  private readonly now: () => number;
  private readonly timers: Timers;
  private readonly random: () => number;
  private readonly o: Required<
    Pick<MockGatewayOptions, 'heartbeatMs' | 'maxHz' | 'statusIntervalMs' | 'idleMs' | 'tickMs'>
  >;
  /** type -> minute start -> count */
  private readonly minutes = new Map<string, Map<number, number>>();
  /** second start -> usage */
  private readonly usage = new Map<number, { accepted: number; rate_limited: number; payload_rejected: number }>();
  private alerts: WireAlert[] = [];
  private lastRecordAt: number;
  private readonly conns = new Set<MockConn>();
  private readonly sessions = new Map<string, Session>();
  private sessionCounter = 0;
  private boots = 0;
  private tickTimer: unknown;
  private alertTimer: unknown;
  private listeners = new Set<() => void>();

  constructor(opts: MockGatewayOptions = {}) {
    this.now = opts.now ?? (() => Date.now());
    this.timers = opts.timers ?? {
      setTimeout: (fn, ms) => setTimeout(fn, ms),
      clearTimeout: (id) => clearTimeout(id as ReturnType<typeof setTimeout>),
      setInterval: (fn, ms) => setInterval(fn, ms),
      clearInterval: (id) => clearInterval(id as ReturnType<typeof setInterval>),
    };
    this.random = opts.random ?? prng(42);
    this.o = {
      heartbeatMs: opts.heartbeatMs ?? 15_000,
      maxHz: opts.maxHz ?? 4,
      statusIntervalMs: opts.statusIntervalMs ?? 5_000,
      idleMs: opts.idleMs ?? 10_000,
      tickMs: opts.tickMs ?? 250,
    };
    this.boot = this.newBoot();
    for (const t of opts.toggles ?? []) this.toggles.add(t);
    this.lastRecordAt = this.now();
    this.prefill();
  }

  /** A transport to this gateway, for RealtimeConnection's factory. */
  transport = (): Transport => new MockTransport(this);

  /** For the debug view: re-render when toggles or connections change. */
  onChange(fn: () => void): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  get connections(): number {
    return this.conns.size;
  }

  setToggle(t: MockToggle, on: boolean): void {
    if (on === this.toggles.has(t)) return;
    if (on) this.toggles.add(t);
    else this.toggles.delete(t);
    for (const c of this.conns) c.sendStatus(); // the gateway sends status on every change of pipeline
    this.changed();
  }

  trigger(a: MockAction): void {
    const conns = [...this.conns];
    if (a === 'drop') for (const c of conns) for (const s of c.session.subs.values()) s.dropNext = true;
    if (a === 'slow') for (const c of conns) c.serverClose(CloseCode.SLOW, 'slow consumer', true);
    if (a === 'kill') {
      // drain: each connection gets its own moment in the window, then the process is gone (a new boot)
      for (const c of conns) {
        const after = 500 + Math.round(this.random() * 1_500);
        c.push({ type: 'goaway', reconnect_after_ms: after, ts: this.now() });
        this.timers.setTimeout(() => c.serverClose(CloseCode.SERVICE_RESTART, 'restart', false), after);
      }
      // from now on a new connection reaches "another process": a resume answers other_instance
      this.restart();
    }
    this.changed();
  }

  /** Stop the gateway's timers (tests, or leaving mock mode). */
  dispose(): void {
    for (const c of [...this.conns]) c.serverClose(CloseCode.SERVICE_RESTART, 'stopped', false);
    this.stopTicking();
    this.listeners.clear();
  }

  // --- connections ---

  attach(conn: MockConn, ticket: string): Session | null {
    if (!ticket) return null;
    if (!this.tickTimer) this.startTicking();
    // the mock ticket names its tenant (`rt1.mock.<tenant>`, src/mocks/handlers.ts); a ticket is tenant-scoped
    const tenantKey = ticket.split('.')[2] || 'demo-acme';
    const s: Session = { id: `s${++this.sessionCounter}`, tenantKey, subs: new Map() };
    this.sessions.set(s.id, s);
    this.conns.add(conn);
    this.changed();
    return s;
  }

  detach(conn: MockConn, keep: boolean): void {
    this.conns.delete(conn);
    for (const sub of conn.session.subs.values()) if (sub.timer !== undefined) this.timers.clearInterval(sub.timer);
    if (keep) conn.session.detachedAt = this.now();
    else this.sessions.delete(conn.session.id);
    if (this.conns.size === 0) this.stopTicking();
    this.changed();
  }

  /** The gateway's resume decision (protocol §6.3). */
  resumeOf(f: SubscribeFrame): { ok: true; held: SubState } | { ok: false; reason: SnapshotReason } {
    const r = f.resume;
    if (!r) return { ok: false, reason: 'expired' };
    if (r.boot !== this.boot) return { ok: false, reason: 'other_instance' };
    const s = this.sessions.get(r.session);
    if (!s || s.detachedAt === undefined || this.now() - s.detachedAt > RESUME_TTL_MS)
      return { ok: false, reason: 'expired' };
    const held = s.subs.get(f.id);
    if (!held || specKey(held.spec) !== specKey(f)) return { ok: false, reason: 'spec_changed' };
    const oldest = held.ring[0];
    const firstKept = oldest && 'seq' in oldest ? oldest.seq : held.seq + 1;
    if (r.seq > held.seq || r.seq < firstKept - 1) return { ok: false, reason: 'gap_too_old' };
    s.subs.delete(f.id);
    if (s.subs.size === 0) this.sessions.delete(s.id);
    return { ok: true, held };
  }

  get pipeline(): PipelineState {
    if (this.toggles.has('stall')) return 'stalled';
    if (this.toggles.has('lag')) return 'lagging';
    if (this.toggles.has('unknown')) return 'unknown';
    return 'live';
  }

  status(): StatusFrame {
    const now = this.now();
    const stalled = this.pipeline === 'stalled';
    return {
      type: 'status',
      ts: now,
      server_time: now,
      pipeline: this.pipeline,
      watermark_ms: stalled ? this.lastRecordAt - 2_000 : now - 1_500,
      last_probe_at: stalled ? this.lastRecordAt : now - 400,
      last_record_at: this.lastRecordAt,
      gateway: { instance: this.instance, draining: false },
      freshness: stalled ? null : { p50_s: 0.9, p99_s: 2.6 },
    };
  }

  get heartbeatMs(): number {
    return this.o.heartbeatMs;
  }
  get maxHz(): number {
    return this.o.maxHz;
  }
  get statusIntervalMs(): number {
    return this.o.statusIntervalMs;
  }
  get idleMs(): number {
    return this.o.idleMs;
  }
  get clock(): number {
    return this.now();
  }
  get timer(): Timers {
    return this.timers;
  }

  // --- data ---

  /** Every retained cell of a subscription, as the client should have it now. */
  cells(spec: SubscribeFrame, top?: string[]): WireCell[] {
    const w = WINDOWS[spec.window];
    if (!w) return [];
    const now = this.now();
    const last = Math.floor(now / w.step) * w.step;
    const starts = Array.from({ length: w.retain }, (_, i) => last - (w.retain - 1 - i) * w.step);
    const all = Object.keys(MOCK_TYPES);
    const out: WireCell[] = [];
    const cell = (t: string, ws: number, count: number, from: string[]): WireCell => {
      const end = ws + w.size;
      return {
        key: `${t}|${ws}`,
        t,
        ws,
        v: project(spec.metric, count, from),
        f: end + 5_000 <= now,
        dts: Math.min(end, this.lastRecordAt),
      };
    };
    // __other__ is a sum of the rest: only for additive metrics
    const types = top ? (ADDITIVE_METRICS.includes(spec.metric) ? [...top, OTHER_TYPE] : top) : spec.types;
    for (const t of types) {
      const members = t === TOTAL_TYPE ? all : t === OTHER_TYPE ? all.filter((x) => !top?.includes(x)) : [t];
      if (!members.every((m) => m in MOCK_TYPES)) continue;
      for (const ws of starts) out.push(cell(t, ws, this.count(members, ws, w.size), members));
    }
    return out;
  }

  /**
   * The N busiest types (protocol §4.6): by count in the newest final minute (final 5 s after it ends), ties by
   * name.
   */
  topTypes(n: number): string[] {
    const ws = Math.floor((this.now() - 5_000 - MINUTE) / MINUTE) * MINUTE;
    return Object.keys(MOCK_TYPES)
      .map((t) => [t, this.minutes.get(t)?.get(ws) ?? 0] as const)
      .sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1))
      .slice(0, n)
      .map(([t]) => t);
  }

  alertsNow(): WireAlert[] {
    const now = this.now();
    return this.alerts.filter(
      (a) => a.state !== 'OK' && (a.state !== 'RESOLVED' || now - a.occurred_at <= RECENT_ALERTS_MS),
    );
  }

  /** The tenant's last USAGE_WINDOW_S seconds: demo-noisy / demo-globex from the demo script, the rest ingested. */
  usageNow(tenant = 'demo-acme'): WireUsage[] {
    // complete seconds only, like the gateway (a sample is the difference between two reads, one second apart)
    const now = Math.floor(this.now() / 1000) * 1000 - 1000;
    const out: WireUsage[] = [];
    for (let ts = now - (USAGE_WINDOW_S - 1) * 1000; ts <= now; ts += 1000) {
      const scripted = scriptedSecond(tenant, ts);
      if (scripted) {
        out.push(scripted);
        continue;
      }
      const u = this.usage.get(ts);
      out.push({
        key: String(ts),
        ts,
        accepted: u?.accepted ?? 0,
        rate_limited: u?.rate_limited ?? 0,
        payload_rejected: u?.payload_rejected ?? 0,
      });
    }
    return out;
  }

  private count(types: string[], ws: number, size: number): number {
    let n = 0;
    for (const t of types) {
      const m = this.minutes.get(t);
      if (!m) continue;
      for (let s = ws; s < ws + size; s += MINUTE) n += m.get(s) ?? 0;
    }
    return Math.round(n);
  }

  private prefill(): void {
    const now = this.now();
    const thisMinute = Math.floor(now / MINUTE) * MINUTE;
    const r = prng(7);
    for (const t of Object.keys(MOCK_TYPES)) {
      const m = new Map<number, number>();
      for (let i = 24 * 60; i >= 1; i--) {
        const ws = thisMinute - i * MINUTE;
        const daily = 1 + 0.35 * Math.sin(((ws / 3_600_000) % 24) * (Math.PI / 12));
        m.set(ws, Math.round(rateAt(t, ws) * 60 * daily * (0.85 + 0.3 * r())));
      }
      m.set(thisMinute, Math.round(rateAt(t, now) * ((now - thisMinute) / 1000)));
      this.minutes.set(t, m);
    }
    const total = Object.values(MOCK_TYPES).reduce((a, b) => a + b, 0);
    const second = Math.floor(now / 1000) * 1000;
    for (let i = USAGE_WINDOW_S; i >= 1; i--) {
      this.usage.set(second - i * 1000, {
        accepted: Math.round(total * (0.85 + 0.3 * r())),
        rate_limited: 0,
        payload_rejected: r() < 0.05 ? 1 : 0,
      });
    }
    const resolvedAt = now - 22 * MINUTE;
    const firingSince = Math.floor((now - 3 * MINUTE) / MINUTE) * MINUTE;
    this.alerts = [
      alert('r_checkout', 'Checkout errors above 2%', 'FIRING', 2, firingSince, 3.4, 2, 'critical', now - 2 * MINUTE),
      alert('r_signup', 'Sign-ups stopped', 'RESOLVED', 3, resolvedAt - 10 * MINUTE, null, null, 'warning', resolvedAt),
    ];
  }

  private startTicking(): void {
    this.tickTimer = this.timers.setInterval(() => this.ingest(), this.o.tickMs);
    this.alertTimer = this.timers.setInterval(() => this.cycleAlert(), 45_000);
  }

  private stopTicking(): void {
    if (this.tickTimer !== undefined) this.timers.clearInterval(this.tickTimer);
    if (this.alertTimer !== undefined) this.timers.clearInterval(this.alertTimer);
    this.tickTimer = this.alertTimer = undefined;
  }

  private lastIngestAt: number | undefined;

  private ingest(): void {
    if (this.toggles.has('stall') || this.toggles.has('idle') || this.toggles.has('late')) {
      this.lastIngestAt = undefined; // stopped traffic is not owed afterwards
      return;
    }
    const now = this.now();
    const minute = Math.floor(now / MINUTE) * MINUTE;
    // the time that really passed (a background tab runs intervals late), at most 5 s so a long sleep is not a burst
    const elapsedS = Math.min(5, Math.max(0, now - (this.lastIngestAt ?? now - this.o.tickMs)) / 1000);
    this.lastIngestAt = now;
    const factor = (this.toggles.has('flood') ? 10 : 1) * elapsedS;
    let offered = 0;
    for (const t of Object.keys(MOCK_TYPES)) {
      const m = this.minutes.get(t)!;
      const add = rateAt(t, now) * factor * (0.7 + 0.6 * this.random());
      offered += add;
      m.set(minute, (m.get(minute) ?? 0) + add);
      m.delete(minute - 24 * 60 * MINUTE);
    }
    const second = Math.floor(now / 1000) * 1000;
    const u = this.usage.get(second) ?? { accepted: 0, rate_limited: 0, payload_rejected: 0 };
    const room = Math.max(0, QUOTA_PER_S * elapsedS);
    u.accepted += Math.round(Math.min(offered, room));
    u.rate_limited += Math.round(Math.max(0, offered - room));
    this.usage.set(second, u);
    this.usage.delete(second - (USAGE_WINDOW_S + 5) * 1000);
    this.lastRecordAt = now;
  }

  private cycleAlert(): void {
    if (this.toggles.has('stall')) return;
    const now = this.now();
    const i = this.alerts.findIndex((a) => a.rule_id === 'r_latency');
    const prev = this.alerts[i];
    const next: Record<string, [WireAlert['transition'], WireAlert['state'], number]> = {
      none: ['PENDING', 'PENDING', 1],
      PENDING: ['FIRING', 'FIRING', 2],
      FIRING: ['RESOLVED', 'RESOLVED', 3],
      RESOLVED: ['PENDING', 'PENDING', 1],
    };
    const [transition, state, seq] = next[prev?.state ?? 'none'] ?? ['PENDING', 'PENDING', 1];
    const ws = Math.floor(now / MINUTE) * MINUTE - MINUTE;
    const a = alert('r_latency', 'Payments slower than usual', state, seq, ws, 640, 500, 'warning', now);
    a.transition = transition;
    if (prev && seq > 1) a.alert_id = prev.alert_id;
    if (i >= 0) this.alerts[i] = a;
    else this.alerts.unshift(a);
  }

  private restart(): void {
    this.boot = this.newBoot();
    this.sessions.clear();
    this.changed();
  }

  private newBoot(): string {
    // a restart counter as well as the random part: a fixed `random` (tests) still gives every process its own boot
    return `b${++this.boots}${Math.floor(this.random() * 1e9).toString(36)}`;
  }

  private changed(): void {
    for (const fn of this.listeners) fn();
  }
}

function alert(
  rule: string,
  name: string,
  state: WireAlert['state'],
  seq: number,
  ws: number,
  value: number | null,
  threshold: number | null,
  severity: string,
  at: number,
): WireAlert {
  return {
    key: rule,
    rule_id: rule,
    rule_name: name,
    alert_id: `${rule}:${ws}`,
    seq,
    transition: state === 'OK' ? 'PENDING_CANCELLED' : state,
    state,
    window_start: ws,
    window_end: ws + MINUTE,
    value,
    threshold,
    reason: null,
    severity,
    occurred_at: at,
  };
}

/** A plausible value of `metric` for a window with `count` events of `types`. */
function project(metric: Metric, count: number, types: string[]): number | null {
  const unit = types.length === 1 && types[0] === 'payment.captured' ? 54.2 : 31.5;
  switch (metric) {
    case 'count':
      return count;
    case 'value_count':
      return Math.round(count * 0.92);
    case 'sum':
      return Math.round(count * 0.92 * unit * 100) / 100;
    case 'avg':
      return count ? unit : null;
    case 'min':
      return count ? Math.round(unit * 0.08 * 100) / 100 : null;
    case 'max':
      return count ? Math.round(unit * 6.4 * 100) / 100 : null;
  }
}

const specKey = (f: SubscribeFrame) => JSON.stringify([f.channel, f.metric, f.window, f.types, f.top ?? null]);
const fingerprint = (v: unknown) => JSON.stringify(v);

/** One connection's server side. */
class MockConn {
  session!: Session;
  private readonly gw: MockGateway;
  private readonly cb: TransportCallbacks;
  private readonly outbox: ServerFrame[] = [];
  private flushTimer: unknown;
  private statusTimer: unknown;
  private closed = false;

  constructor(gw: MockGateway, cb: TransportCallbacks) {
    this.gw = gw;
    this.cb = cb;
  }

  start(ticket: string): void {
    const s = this.gw.attach(this, ticket);
    if (!s) return this.serverClose(CloseCode.UNAUTHORIZED, 'no ticket', false);
    this.session = s;
    this.cb.onOpen();
    const now = this.gw.clock;
    this.push({
      type: 'hello',
      protocol: PROTOCOL_VERSION,
      session: s.id,
      boot: this.gw.boot,
      instance: this.gw.instance,
      heartbeat_ms: this.gw.heartbeatMs,
      max_hz: this.gw.maxHz,
      server_time: now,
      limits: { max_subs: 20, max_types_per_sub: 50, max_frame_bytes: 4096, client_msg_rate: 20 },
    });
    this.sendStatus();
    this.statusTimer = this.gw.timer.setInterval(() => this.sendStatus(), this.gw.statusIntervalMs);
  }

  receive(raw: string): void {
    if (this.closed) return;
    const r = parseClientFrame(raw, { windows: Object.keys(WINDOWS) });
    if (!r.ok) return this.push({ type: 'error', code: r.code, message: r.message, ...(r.sub ? { sub: r.sub } : {}) });
    this.handle(r.frame);
  }

  sendStatus(): void {
    if (!this.closed) this.push(this.gw.status());
  }

  push(f: ServerFrame): void {
    if (this.closed || this.gw.toggles.has('silent')) return; // silent: nothing reaches the client
    this.outbox.push(f);
    if (this.flushTimer === undefined) {
      this.flushTimer = this.gw.timer.setTimeout(() => {
        this.flushTimer = undefined;
        for (const x of this.outbox.splice(0)) if (!this.closed) this.cb.onFrame(x);
      }, 0);
    }
  }

  /** The server ends the connection (the client sees onClose). `keep`: hold the session for resume. */
  serverClose(code: number, reason: string, keep: boolean): void {
    if (this.closed) return;
    this.end(keep);
    this.gw.timer.setTimeout(() => this.cb.onClose(code, reason), 0);
  }

  /** The client closed: the gateway keeps the session for resume (protocol §6.3). */
  clientClose(): void {
    if (!this.closed) this.end(true);
  }

  private end(keep: boolean): void {
    this.closed = true;
    if (this.statusTimer !== undefined) this.gw.timer.clearInterval(this.statusTimer);
    if (this.flushTimer !== undefined) this.gw.timer.clearTimeout(this.flushTimer);
    this.outbox.length = 0;
    if (this.session) this.gw.detach(this, keep);
  }

  private handle(f: ClientFrame): void {
    switch (f.type) {
      case 'ping':
        return this.push({ type: 'pong', ...(f.ts !== undefined ? { ts: f.ts } : {}), server_time: this.gw.clock });
      case 'subscribe':
        return this.subscribe(f);
      case 'unsubscribe': {
        const s = this.session.subs.get(f.id);
        if (s?.timer !== undefined) this.gw.timer.clearInterval(s.timer);
        this.session.subs.delete(f.id);
        return;
      }
      case 'resync': {
        const s = this.session.subs.get(f.sub);
        if (!s) return this.push({ type: 'error', code: 'bad_request', message: 'no such subscription', sub: f.sub });
        const now = this.gw.clock;
        if (now - s.lastResyncAt < RESYNC_MIN_MS) {
          return this.push({
            type: 'error',
            code: 'resync_limited',
            message: `at most one resync per ${RESYNC_MIN_MS} ms per subscription`,
            sub: f.sub,
          });
        }
        s.lastResyncAt = now;
        return this.snapshot(s, 'client');
      }
    }
  }

  private subscribe(f: SubscribeFrame): void {
    if (this.session.subs.has(f.id)) {
      return this.push({ type: 'error', code: 'bad_request', message: `subscription ${f.id} exists`, sub: f.id });
    }
    const rateHz = Math.min(this.gw.maxHz, Math.max(0.2, f.max_hz ?? this.gw.maxHz));
    let s: SubState;
    if (f.resume) {
      const r = this.gw.resumeOf(f);
      if (r.ok) {
        s = r.held;
        this.session.subs.set(f.id, s);
        const from = f.resume.seq;
        this.push({ type: 'resumed', sub: f.id, from });
        for (const x of s.ring) if ('seq' in x && x.seq > from) this.push(x);
        this.startTimer(s, rateHz);
        this.tick(s); // what changed while detached
        return;
      }
      s = this.fresh(f);
      this.session.subs.set(f.id, s);
      this.snapshot(s, r.reason, false);
    } else {
      s = this.fresh(f);
      this.session.subs.set(f.id, s);
      this.snapshot(s);
    }
    this.startTimer(s, rateHz);
  }

  private fresh(spec: SubscribeFrame): SubState {
    return {
      spec,
      seq: 0,
      sent: new Map(),
      ring: [],
      lastDataAt: 0,
      idleSent: false,
      dropNext: false,
      lastResyncAt: 0,
    };
  }

  private startTimer(s: SubState, rateHz: number): void {
    if (s.timer !== undefined) this.gw.timer.clearInterval(s.timer);
    s.timer = this.gw.timer.setInterval(() => this.tick(s), Math.round(1000 / rateHz));
  }

  private snapshot(s: SubState, reason?: SnapshotReason, resumed?: false): void {
    const now = this.gw.clock;
    const rate_hz = Math.min(this.gw.maxHz, Math.max(0.2, s.spec.max_hz ?? this.gw.maxHz));
    const base = {
      type: 'snapshot' as const,
      sub: s.spec.id,
      seq: ++s.seq,
      ts: now,
      rate_hz,
      ...(reason ? { reason } : {}),
      ...(resumed === false ? { resumed } : {}),
    };
    s.sent.clear();
    let frame: ServerFrame;
    if (s.spec.channel === 'alerts') {
      const data = this.gw.alertsNow();
      for (const a of data) s.sent.set(a.key, fingerprint(a));
      frame = { ...base, channel: 'alerts', recent_ms: RECENT_ALERTS_MS, data };
    } else if (s.spec.channel === 'usage') {
      const data = this.gw.usageNow(this.session.tenantKey);
      for (const u of data) s.sent.set(u.key, fingerprint(u));
      frame = { ...base, channel: 'usage', window_s: USAGE_WINDOW_S, data };
    } else {
      s.top = s.spec.top ? this.gw.topTypes(s.spec.top) : undefined;
      const data = this.gw.cells(s.spec, s.top);
      for (const c of data) s.sent.set(c.key, fingerprint([c.v, c.f]));
      frame = {
        ...base,
        window: s.spec.window,
        metric: s.spec.metric,
        data,
        truncated: false,
        ...(s.top ? { top: s.top } : {}),
      };
    }
    s.lastDataAt = now;
    s.idleSent = false;
    this.record(s, frame);
  }

  /** One rate tick: what changed since the last frame, latest per key (conflation). */
  private tick(s: SubState): void {
    const now = this.gw.clock;
    let data: unknown[];
    let topChanged = false;
    const keys = new Map<string, string>();
    if (s.spec.channel === 'alerts') {
      data = this.gw.alertsNow();
      for (const a of data as WireAlert[]) keys.set(a.key, fingerprint(a));
    } else if (s.spec.channel === 'usage') {
      data = this.gw.usageNow(this.session.tenantKey);
      for (const u of data as WireUsage[]) keys.set(u.key, fingerprint(u));
    } else {
      if (s.spec.top) {
        const top = this.gw.topTypes(s.spec.top);
        if (top.join() !== s.top?.join()) {
          s.top = top; // membership or order changed: the new list goes with this update (protocol §4.6)
          topChanged = true;
        }
      }
      data = this.gw.cells(s.spec, s.top);
      for (const c of data as WireCell[]) keys.set(c.key, fingerprint([c.v, c.f]));
    }
    const changed = (data as { key: string }[]).filter((x) => s.sent.get(x.key) !== keys.get(x.key));
    const remove = [...s.sent.keys()].filter((k) => !keys.has(k));
    if (changed.length === 0 && remove.length === 0 && !topChanged) {
      const quiet = !this.gw.toggles.has('late'); // late: the gateway does not know the input is merely delayed
      if (quiet && !s.idleSent && this.gw.pipeline === 'live' && now - s.lastDataAt >= this.gw.idleMs) {
        s.idleSent = true;
        this.push({ type: 'idle', sub: s.spec.id, since: s.lastDataAt, ts: now });
      }
      return;
    }
    s.sent = keys;
    s.lastDataAt = now;
    s.idleSent = false;
    if (s.dropNext) {
      s.dropNext = false;
      s.seq++; // a frame "lost" on the way: the client sees the next seq as a gap
    }
    const base = {
      type: 'update' as const,
      sub: s.spec.id,
      seq: ++s.seq,
      ts: now,
      ...(remove.length ? { remove } : {}),
      ...(topChanged ? { top_changed: true as const, top: s.top } : {}),
    };
    const frame: ServerFrame =
      s.spec.channel === 'alerts'
        ? { ...base, data: changed as WireAlert[] }
        : s.spec.channel === 'usage'
          ? { ...base, data: changed as WireUsage[] }
          : { ...base, data: changed as WireCell[] };
    this.record(s, frame);
  }

  private record(s: SubState, f: ServerFrame): void {
    s.ring.push(f);
    if (s.ring.length > RESUME_FRAMES) s.ring.shift();
    this.push(f);
  }
}

/** The Transport the connection core drives; each open() is one connection to the mock gateway. */
class MockTransport implements Transport {
  readonly kind = 'mock' as const;
  readonly bidirectional = true;
  private conn: MockConn | null = null;
  private readonly gw: MockGateway;

  constructor(gw: MockGateway) {
    this.gw = gw;
  }

  open(req: OpenRequest, cb: TransportCallbacks): void {
    const conn = new MockConn(this.gw, {
      onOpen: () => cb.onOpen(),
      onFrame: (f) => {
        if (this.conn === conn) cb.onFrame(f);
      },
      onClose: (code, reason) => {
        if (this.conn !== conn) return;
        this.conn = null;
        cb.onClose(code, reason);
      },
    });
    this.conn = conn;
    conn.start(req.ticket);
  }

  send(frame: OutgoingFrame): void {
    this.conn?.receive(JSON.stringify(frame));
  }

  close(): void {
    const c = this.conn;
    this.conn = null;
    c?.clientClose();
  }
}

/** `?mock=stall,flood`: toggles to start with (mock mode only). */
export function togglesFromUrl(search: string): MockToggle[] {
  const v = new URLSearchParams(search).get('mock') ?? '';
  return v.split(',').filter((x): x is MockToggle => (MOCK_TOGGLES as readonly string[]).includes(x));
}

let shared: MockGateway | undefined;
/** One mock gateway per page (mock mode), so its faults outlive a remount. Starts with the `?mock=` toggles. */
export function sharedMockGateway(): MockGateway {
  // a 5 s heartbeat (the gateway's default is 15 s), so "offline" shows after 10 s of silence instead of 30 s
  shared ??= new MockGateway({ toggles: togglesFromUrl(window.location.search), heartbeatMs: 5_000 });
  return shared;
}
