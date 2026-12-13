import {
  ClockOffset,
  DEFAULT_HEARTBEAT_MS,
  OFFLINE_HEARTBEATS,
  SeqTracker,
  closeAction,
  type CloseAction,
  type HelloFrame,
  type ServerFrame,
} from '@eventpulse/realtime-protocol';
import { Backoff, closeFloorMs, type BackoffOptions } from './backoff';
import type { SubscribeSpec, Transport, TransportFactory, TransportKind } from './transport';
import { debug } from '../lib/debug';

// One realtime connection to the gateway, with no React and no Redux: the client duties of the server plan's
// hand-offs (protocol §3.4, §5, §6, §9.2). The realtime middleware (dashboard plan step 2) is its only user.
//
//   idle -> ticketing -> connecting -> open (hello) --close--> backoff -> ticketing ...
//                                                    \-> stopped (no access, bad or revoked key)
//
// - every attempt uses a new single-use ticket (protocol §3.1)
// - every close goes through closeAction(code); delays are full-jitter backoff with the server's floors
// - subscriptions are kept across reconnects and resumed with the previous hello's session and boot (§6.3)
// - SeqTracker per subscription: gaps ask for a resync (WS) or reopen the stream (SSE, one-way)
// - offline: no frame for 2 x heartbeat_ms. A browser cannot see WebSocket ping frames or SSE comments, so the
//   gateway's 5 s `status` and, on WebSocket, our own ping / pong keep a live connection talking.

export type ConnectionPhase = 'idle' | 'ticketing' | 'connecting' | 'open' | 'backoff' | 'stopped';

/** Why the connection stopped for good (the UI asks the user to act). */
// A revoked key (4010) is not a stop of its own: closeAction says "new ticket", and the ticket request then fails with
// 401, which is `bad_key`. One table decides, as the plan asks.
export type StopReason = 'forbidden' | 'bad_key';

export interface ConnectionState {
  phase: ConnectionPhase;
  transport: TransportKind;
  /** failed attempts since the last stable connection */
  attempt: number;
  /** when phase is backoff: ms until the next attempt */
  retryInMs?: number;
  lastClose?: { code: number | undefined; reason: string; action: CloseAction };
  stopReason?: StopReason;
  /** from the current hello */
  instance?: string;
  heartbeatMs: number;
}

export type TicketResult =
  | { ok: true; ticket: string }
  /** the API key is wrong or revoked: stop */
  | { ok: false; reason: 'bad_key' }
  /** try again later (429 with Retry-After, 503, network) */
  | { ok: false; reason: 'retry'; retryAfterMs?: number };

export interface ConnectionSink {
  /** frames to apply: hello, status, idle, goaway, error, resumed, and every snapshot / update / resync that passed
   *  the sequence check (duplicates and frames after a gap never reach the sink) */
  onFrame(frame: ServerFrame, receivedAt: number): void;
  onState(state: ConnectionState): void;
  /** a subscription waits for a new snapshot (gap or server resync) or has one again */
  onResyncing(sub: string, resyncing: boolean): void;
}

export interface Timers {
  setTimeout(fn: () => void, ms: number): unknown;
  clearTimeout(id: unknown): void;
  setInterval(fn: () => void, ms: number): unknown;
  clearInterval(id: unknown): void;
}

export interface ConnectionDeps {
  transport: TransportFactory;
  getTicket: () => Promise<TicketResult>;
  sink: ConnectionSink;
  now?: () => number;
  timers?: Timers;
  random?: () => number;
  backoff?: BackoffOptions;
  /** no hello within this after starting an attempt: give up on it (default 10 s) */
  connectTimeoutMs?: number;
  /** how often a still-resyncing subscription asks again after `resync_limited` (default 2 s, the gateway's) */
  resyncRetryMs?: number;
}

const browserTimers: Timers = {
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (id) => clearTimeout(id as ReturnType<typeof setTimeout>),
  setInterval: (fn, ms) => setInterval(fn, ms),
  clearInterval: (id) => clearInterval(id as ReturnType<typeof setInterval>),
};

interface Sub {
  spec: SubscribeSpec;
  seq: SeqTracker;
  resyncTimer?: unknown;
}

export class RealtimeConnection {
  readonly clock = new ClockOffset();
  private readonly deps: Required<Omit<ConnectionDeps, 'backoff'>>;
  private readonly backoff: Backoff;
  private readonly subs = new Map<string, Sub>();
  private transport: Transport | null = null;
  private state: ConnectionState;
  /** session and boot of the last hello: what a reconnect resumes from */
  private resumeFrom: { session: string; boot: string } | undefined;
  /** SSE: the last event id seen, so a new EventSource (new ticket) resumes where the old one stopped */
  private sseLastEventId: string | undefined;
  /** goaway: reconnect no sooner than this (local ms); the server closes about then (protocol §5.2, step 8) */
  private goawayUntil = 0;
  private lastFrameAt = 0;
  private attemptId = 0;
  private retryTimer: unknown;
  private connectTimer: unknown;
  private watchTimer: unknown;
  private pingTimer: unknown;
  private reopenTimer: unknown;

  constructor(deps: ConnectionDeps) {
    this.deps = {
      now: () => Date.now(),
      timers: browserTimers,
      random: Math.random,
      connectTimeoutMs: 10_000,
      resyncRetryMs: 2_000,
      ...deps,
    };
    this.backoff = new Backoff({ random: this.deps.random, ...deps.backoff });
    const kind = deps.transport().kind; // a transport does nothing until open(): this one is only asked its kind
    this.state = { phase: 'idle', transport: kind, attempt: 0, heartbeatMs: DEFAULT_HEARTBEAT_MS };
  }

  get current(): Readonly<ConnectionState> {
    return this.state;
  }

  /** Gateway-clock now (protocol §9.2). */
  gatewayNow(): number {
    return this.deps.now() + this.clock.offset;
  }

  /** Local ms since the last frame of any kind (0 before the first): the data-age rule's offline input. */
  sinceLastFrameMs(): number {
    return this.lastFrameAt ? this.deps.now() - this.lastFrameAt : 0;
  }

  /** Last seq applied per subscription (for tests and the debug view). */
  lastSeq(sub: string): number | undefined {
    return this.subs.get(sub)?.seq.last;
  }

  start(): void {
    if (this.state.phase !== 'idle' && this.state.phase !== 'stopped') return;
    this.backoff.reset();
    this.setState({ phase: 'idle', attempt: 0, stopReason: undefined, retryInMs: undefined });
    void this.attempt();
  }

  /** Close and forget the connection's state (subscriptions are kept, so start() resubscribes them). */
  stop(): void {
    this.attemptId++;
    this.clearTimers();
    this.dropTransport();
    this.resumeFrom = undefined;
    this.sseLastEventId = undefined;
    this.setState({ phase: 'idle', retryInMs: undefined });
  }

  subscribe(spec: SubscribeSpec): void {
    const existing = this.subs.get(spec.id);
    if (existing && JSON.stringify(existing.spec) === JSON.stringify(spec)) return;
    if (existing?.resyncTimer !== undefined) this.deps.timers.clearTimeout(existing.resyncTimer);
    this.subs.set(spec.id, { spec, seq: new SeqTracker() });
    if (this.state.phase !== 'open' || !this.transport) return;
    if (!this.transport.bidirectional) return this.scheduleReopen();
    // a changed spec under the same id: the gateway refuses a duplicate id, so drop the old one first
    if (existing) this.transport.send({ type: 'unsubscribe', id: spec.id });
    this.transport.send({ type: 'subscribe', ...spec });
  }

  unsubscribe(id: string): void {
    const s = this.subs.get(id);
    if (!s) return;
    if (s.resyncTimer !== undefined) this.deps.timers.clearTimeout(s.resyncTimer);
    this.subs.delete(id);
    if (this.state.phase !== 'open' || !this.transport) return;
    if (this.transport.bidirectional) this.transport.send({ type: 'unsubscribe', id });
    else this.scheduleReopen();
  }

  // --- attempts ---

  private async attempt(): Promise<void> {
    const id = ++this.attemptId;
    this.setState({ phase: 'ticketing', retryInMs: undefined });
    let t: TicketResult;
    try {
      t = await this.deps.getTicket();
    } catch {
      t = { ok: false, reason: 'retry' };
    }
    if (id !== this.attemptId) return; // stopped or superseded meanwhile
    if (!t.ok) {
      if (t.reason === 'bad_key') return this.halt('bad_key');
      return this.retry(t.retryAfterMs ?? 0);
    }
    this.open(t.ticket, id);
  }

  private open(ticket: string, id: number): void {
    this.dropTransport();
    const tr = this.deps.transport();
    this.transport = tr;
    this.setState({ phase: 'connecting', transport: tr.kind });
    this.connectTimer = this.deps.timers.setTimeout(() => {
      if (id === this.attemptId && this.state.phase === 'connecting') this.onClosed(undefined, 'no hello in time');
    }, this.deps.connectTimeoutMs);

    const subs = [...this.subs.values()].map((s) => s.spec);
    tr.open(
      { ticket, subs, lastEventId: tr.kind === 'sse' ? this.sseLastEventId : undefined },
      {
        onOpen: () => {},
        onFrame: (f) => {
          if (id === this.attemptId && this.transport === tr) this.onFrame(f);
        },
        onClose: (code, reason) => {
          if (id === this.attemptId && this.transport === tr) this.onClosed(code, reason);
        },
      },
    );
  }

  private onClosed(code: number | undefined, reason: string): void {
    this.clearConnectionTimers();
    this.dropTransport();
    const action: CloseAction = code === undefined ? 'reconnect' : closeAction(code);
    const lastClose = { code, reason, action };
    debug('realtime closed', code, reason, action);
    if (action === 'stop') return this.halt('forbidden', lastClose);
    // reconnect_after_ms counts from the goaway frame, not from the close that follows it
    const goawayFloor = Math.max(0, this.goawayUntil - this.deps.now());
    this.goawayUntil = 0;
    const floor = Math.max(closeFloorMs(code), goawayFloor);
    this.retry(floor, lastClose);
  }

  private retry(floorMs: number, lastClose?: ConnectionState['lastClose']): void {
    const delay = this.backoff.next(this.deps.now(), floorMs);
    const id = this.attemptId;
    this.setState({ phase: 'backoff', attempt: this.backoff.attempts, retryInMs: Math.round(delay), lastClose });
    this.retryTimer = this.deps.timers.setTimeout(() => {
      if (id === this.attemptId) void this.attempt();
    }, delay);
  }

  private halt(reason: StopReason, lastClose?: ConnectionState['lastClose']): void {
    this.attemptId++;
    this.clearTimers();
    this.dropTransport();
    this.setState({ phase: 'stopped', stopReason: reason, retryInMs: undefined, lastClose });
  }

  // --- frames ---

  private onFrame(f: ServerFrame): void {
    const at = this.deps.now();
    this.lastFrameAt = at;
    if ('server_time' in f && typeof f.server_time === 'number') this.clock.observe(f.server_time, at);
    else if ('ts' in f && typeof f.ts === 'number') this.clock.observe(f.ts, at);

    switch (f.type) {
      case 'hello':
        return this.onHello(f, at);
      case 'goaway':
        this.goawayUntil = at + Math.max(0, f.reconnect_after_ms);
        break;
      case 'resumed': {
        const s = this.subs.get(f.sub);
        if (!s) return;
        s.seq.onResumed(f.from);
        if (!s.seq.resyncing) this.deps.sink.onResyncing(f.sub, false);
        break;
      }
      case 'snapshot':
      case 'update':
      case 'resync': {
        const s = this.subs.get(f.sub);
        if (!s) return; // a subscription we dropped
        const wasResyncing = s.seq.resyncing;
        const action = s.seq.onFrame(f);
        if (f.type === 'resync') {
          this.deps.sink.onFrame(f, at);
          this.deps.sink.onResyncing(f.sub, true);
          return;
        }
        if (action === 'gap') return this.onGap(f.sub, s);
        if (action !== 'apply') return;
        this.deps.sink.onFrame(f, at);
        if (wasResyncing && !s.seq.resyncing) this.deps.sink.onResyncing(f.sub, false);
        return;
      }
      case 'error':
        if (f.code === 'resync_limited' && f.sub) this.retryResync(f.sub);
        break;
      default:
        break;
    }
    this.deps.sink.onFrame(f, at);
  }

  private onHello(f: HelloFrame, at: number): void {
    this.clearConnectionTimers();
    const previous = this.resumeFrom;
    this.resumeFrom = { session: f.session, boot: f.boot };
    this.backoff.connected(at);
    this.setState({
      phase: 'open',
      instance: f.instance,
      heartbeatMs: f.heartbeat_ms || DEFAULT_HEARTBEAT_MS,
      retryInMs: undefined,
      stopReason: undefined,
    });
    this.deps.sink.onFrame(f, at);
    this.startWatch();
    const tr = this.transport;
    if (!tr?.bidirectional) return; // SSE: the URL carried the subscriptions (and Last-Event-ID the resume)
    for (const s of this.subs.values()) {
      const last = s.seq.last;
      const resume =
        previous && last !== undefined ? { session: previous.session, boot: previous.boot, seq: last } : undefined;
      tr.send({ type: 'subscribe', ...s.spec, ...(resume ? { resume } : {}) });
    }
  }

  private onGap(sub: string, s: Sub): void {
    debug('gap on', sub, 'after seq', s.seq.last);
    this.deps.sink.onResyncing(sub, true);
    if (this.transport?.bidirectional) this.transport.send({ type: 'resync', sub });
    else this.scheduleReopen(); // SSE cannot ask: a new stream starts every subscription from a snapshot
  }

  private retryResync(sub: string): void {
    const s = this.subs.get(sub);
    if (!s || s.resyncTimer !== undefined) return;
    s.resyncTimer = this.deps.timers.setTimeout(() => {
      s.resyncTimer = undefined;
      if (this.subs.get(sub) === s && s.seq.resyncing && this.state.phase === 'open') {
        this.transport?.send({ type: 'resync', sub });
      }
    }, this.deps.resyncRetryMs);
  }

  /** SSE: the subscription list changed, or a gap: a new stream (batched, so several changes cost one reconnect). */
  private scheduleReopen(): void {
    if (this.reopenTimer !== undefined) return;
    this.reopenTimer = this.deps.timers.setTimeout(() => {
      this.reopenTimer = undefined;
      if (this.state.phase !== 'open') return;
      for (const s of this.subs.values()) s.seq = new SeqTracker(); // fresh snapshots, no resume
      this.dropTransport();
      this.sseLastEventId = undefined;
      void this.attempt();
    }, 50);
  }

  // --- liveness ---

  private startWatch(): void {
    const { timers } = this.deps;
    this.stopWatch();
    const hb = this.state.heartbeatMs;
    this.watchTimer = timers.setInterval(() => {
      if (this.state.phase !== 'open') return;
      if (this.deps.now() - this.lastFrameAt > OFFLINE_HEARTBEATS * hb) this.onClosed(undefined, 'offline: no frames');
    }, 1_000);
    if (this.transport?.bidirectional) {
      this.pingTimer = timers.setInterval(
        () => {
          if (this.state.phase === 'open') this.transport?.send({ type: 'ping', ts: this.deps.now() });
        },
        Math.max(1_000, hb / 2),
      );
    }
  }

  private stopWatch(): void {
    if (this.watchTimer !== undefined) this.deps.timers.clearInterval(this.watchTimer);
    if (this.pingTimer !== undefined) this.deps.timers.clearInterval(this.pingTimer);
    this.watchTimer = this.pingTimer = undefined;
  }

  // --- housekeeping ---

  private dropTransport(): void {
    const tr = this.transport;
    this.transport = null;
    if (tr && 'lastEventId' in tr && typeof tr.lastEventId === 'string') this.sseLastEventId = tr.lastEventId;
    tr?.close();
  }

  private clearConnectionTimers(): void {
    if (this.connectTimer !== undefined) this.deps.timers.clearTimeout(this.connectTimer);
    this.connectTimer = undefined;
    this.stopWatch();
  }

  private clearTimers(): void {
    this.clearConnectionTimers();
    for (const t of [this.retryTimer, this.reopenTimer]) if (t !== undefined) this.deps.timers.clearTimeout(t);
    this.retryTimer = this.reopenTimer = undefined;
    for (const s of this.subs.values()) {
      if (s.resyncTimer !== undefined) this.deps.timers.clearTimeout(s.resyncTimer);
      s.resyncTimer = undefined;
    }
  }

  private setState(patch: Partial<ConnectionState>): void {
    this.state = { ...this.state, ...patch };
    this.deps.sink.onState(this.state);
  }
}
