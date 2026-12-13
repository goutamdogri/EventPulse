// Subscriptions, the subscription index and the frames of a subscription (plan steps 2.4, 3, 4, 5). Transport-neutral:
// WS and SSE subscriptions go through the same functions, so both deliver the same frames.
//
//   subscribe    register + snapshot: every retained cell of every type in the filter, projected to the metric; then
//                the subscription joins its group in the GroupScheduler (core/scheduler.ts), which sends the updates.
//                With `resume`: the decision table in resumeOrSnapshot() (step 5.3)
//   change       a CellChange from the store goes to the scheduler, which routes it to the groups of that
//                (tenant, spec) whose filter has the type
//   unsubscribe  out of the index and the scheduler
//   session end  detached (kept for resume, core/resume.ts) or dropped
//
// Sequencing (step 5.1): seq starts at 1 with the snapshot and grows by exactly 1 per frame of the subscription
// (snapshot, update, resync). Every such frame is serialized once, sent, and kept in the subscription's ring of the
// last GW_RESUME_FRAMES frames (bounded in bytes too), which a resume replays verbatim.
//
// The tenant of a subscription is its session's (the ticket's). There is no other input to the routing key, and a
// detached subscription is only resumed by a session of the same tenant.
//
// Step 7: a `top` subscription's snapshot is its group's current top N (core/top.ts) with `top`; its updates may carry
// top_changed + top, which a paused or detached subscription keeps (pendingTop) for the update it gets later. An
// `alerts` subscription's snapshot comes from the AlertStore (PENDING, FIRING, RESOLVED of the last GW_ALERT_RECENT_MS);
// its updates are the latest state per rule, with the same seq, ring, resume and backpressure as aggregates.
//
// Step 10: a `usage` subscription's snapshot is the tenant's last GW_USAGE_WINDOW_S seconds from the UsageStore; its
// updates are new seconds (and removes of the ones that left the window), on the same machinery as alerts.
//
// Step 9 (core/wire.ts): an update's body is serialized once per group flush and shared by every member's frame; a
// snapshot's data once per view until the next change of it (SnapshotCache). Pending state flushed after a pause or a
// resume goes out in frames of at most GW_MAX_CELLS_PER_FRAME items, back to back, seq contiguous.

import type { Metric, SnapshotReason, SubscribeFrame } from '@eventpulse/realtime-protocol';
import type { AlertStore } from '../state/alert-store.js';
import type { UsageStore } from '../state/usage-store.js';
import type { SeriesStore } from '../state/series-store.js';
import type { Backpressure } from './backpressure.js';
import type { ResumeConfig } from './resume.js';
import { ResumeStore } from './resume.js';
import { GroupScheduler, effectiveRate, toWire } from './scheduler.js';
import type { ChannelName, SchedulerHooks, WireItem } from './scheduler.js';
import { topSnapshot } from './top.js';
import type { Session } from './session.js';
import { SnapshotCache, UpdatePayload, spliceJson, updateFrame } from './wire.js';
import type { SerializeHook } from './wire.js';

export { toWire };

export interface RingFrame {
  seq: number;
  type: string;
  text: string;
  bytes: number;
}

export interface Subscription {
  id: string;
  session: Session;
  channel: ChannelName;
  spec: string;
  metric: Metric;
  types: Set<string>;
  /** Step 7: N of a top subscription (types ["*"]); 0 otherwise. */
  top: number;
  /** Update frames per second at most (the client's max_hz clamped to the server's; 0 = every change). */
  rateHz: number;
  /** seq of the last frame sent for this subscription (snapshot = 1). */
  seq: number;
  /** While the connection is paused or detached (steps 4, 5): latest cell per key, and keys removed, since the last frame sent. */
  pending: Map<string, WireItem>;
  pendingRemove: Set<string>;
  /** Step 7: the newest top list of a top_changed update that was merged into pending. */
  pendingTop?: string[];
  /** The next frame must be a snapshot: subscribed while paused, or the pending map overflowed. */
  needsSnapshot: boolean;
  /** Why the deferred snapshot (step 5): overflow -> a server resync frame first. */
  snapshotReason?: SnapshotReason;
  /** Last frames as sent, oldest first (resume replay). */
  ring: RingFrame[];
  ringBytes: number;
  /** The connection ended and the subscription is kept for resume (core/resume.ts). */
  detached: boolean;
  /** Last client-requested resync (rate limit). */
  lastResyncAt: number;
  /** When the last data frame (snapshot or update) was sent (step 6 idle). */
  lastDataAt: number;
  /** `idle` was sent since that frame. */
  idleSent: boolean;
}

export interface ThrottleConfig {
  /** Server maximum (GW_RATE_HZ); 0 = no throttle. */
  rateHz: number;
  tickMs: number;
  now?: () => number;
  random?: () => number;
  hooks?: SchedulerHooks;
}

export interface SnapshotStats {
  cells: number;
  ms: number;
}

/** Outcome of a subscribe that asked to resume: `resumed`, or the reason a snapshot was sent instead. */
export type ResumeResult = 'resumed' | 'other_instance' | 'expired' | 'gap_too_old' | 'tenant_mismatch' | 'spec_changed' | 'overflow';

export interface IndexHooks {
  onSnapshot?: (s: SnapshotStats) => void;
  onUpdate?: (sub: Subscription, frameBytes: number) => void;
  onResync?: (reason: SnapshotReason) => void;
  /** `session`: the connection that asked (step 8 counts each reconnecting connection once). */
  onResume?: (result: ResumeResult, replayedFrames: number, transport: string, session: Session) => void;
  onPendingOverflow?: () => void;
  onResumeEvicted?: (reason: 'ttl' | 'bytes') => void;
  /** Step 9: one serialization of an update body or snapshot data (seconds), or a frame that reused one (null). */
  onSerialize?: SerializeHook;
}

export interface IndexOptions {
  /** This process's boot id (hello.boot): a resume naming another boot is another instance. */
  boot?: string;
  resume?: ResumeConfig;
  /** Pending cells per subscription before a fresh snapshot replaces them (GW_PENDING_MAX_CELLS). */
  pendingMaxCells?: number;
  now?: () => number;
  /** Step 7: the alerts channel's state, and how long a RESOLVED alert stays in snapshots (GW_ALERT_RECENT_MS). */
  alerts?: { store: AlertStore; recentMs: number };
  /** Step 9: most items per update frame (GW_MAX_CELLS_PER_FRAME); unbounded when absent. */
  maxCellsPerFrame?: number;
  /** Step 10: the usage channel's state (null snapshots without it: GW_USAGE=off). */
  usage?: UsageStore;
}

const RESUME_OFF: ResumeConfig = { enabled: false, ttlMs: 30_000, frames: 64, ringBytes: 262_144, maxBytes: 64 * 1024 * 1024 };

/** Merges one update into a subscription's pending state (latest per key). Returns true when it overflowed. */
export function mergePending(sub: Subscription, data: WireItem[], remove: string[], maxCells: number, top?: string[]): boolean {
  if (sub.needsSnapshot) return false; // a fresh snapshot replaces all of it
  if (top) sub.pendingTop = top;
  for (const k of remove) {
    sub.pending.delete(k);
    sub.pendingRemove.add(k);
  }
  for (const c of data) {
    sub.pending.set(c.key, c);
    sub.pendingRemove.delete(c.key);
  }
  if (sub.pending.size + sub.pendingRemove.size <= maxCells) return false;
  sub.pending.clear();
  sub.pendingRemove.clear();
  sub.pendingTop = undefined;
  sub.needsSnapshot = true;
  sub.snapshotReason = 'overflow';
  return true;
}

export class SubscriptionIndex {
  private readonly bySession = new Map<Session, Map<string, Subscription>>();
  private count = 0;
  readonly scheduler: GroupScheduler;
  readonly rateHz: number;
  readonly resumes: ResumeStore;
  /** Set by the gateway; null = always send (unit tests of the index alone). */
  backpressure: Backpressure | null = null;
  private readonly boot: string;
  private readonly pendingMaxCells: number;
  private readonly now: () => number;
  private readonly alerts?: { store: AlertStore; recentMs: number };
  private readonly usage?: UsageStore;
  private readonly maxCellsPerFrame: number;
  private readonly snapshots: SnapshotCache;

  /** throttle null = no throttle (every change sent at once), as GW_RATE_HZ=0. */
  constructor(
    private readonly store: SeriesStore,
    throttle: ThrottleConfig | null,
    private readonly hooks: IndexHooks = {},
    o: IndexOptions = {},
  ) {
    this.rateHz = throttle?.rateHz ?? 0;
    this.boot = o.boot ?? 'boot';
    this.pendingMaxCells = o.pendingMaxCells ?? 10_000;
    this.now = o.now ?? throttle?.now ?? Date.now;
    this.alerts = o.alerts;
    this.usage = o.usage;
    this.maxCellsPerFrame = o.maxCellsPerFrame ?? Infinity;
    const tickMs = throttle?.tickMs ?? 25;
    this.snapshots = new SnapshotCache(tickMs);
    this.scheduler = new GroupScheduler((sub, data, remove, top, payload) => this.sendUpdate(sub, data, remove, top, payload), {
      tickMs,
      now: throttle?.now,
      random: throttle?.random,
      hooks: throttle?.hooks,
      store,
      maxCellsPerFrame: o.maxCellsPerFrame,
    });
    this.resumes = new ResumeStore(o.resume ?? RESUME_OFF, (sub) => this.scheduler.forget(sub), this.now, { onEvicted: (r) => hooks.onResumeEvicted?.(r) });
    store.onChange((c) => {
      this.snapshots.invalidate(`${c.tenant}\u0000${c.spec}`);
      this.scheduler.changed(c);
    });
    o.alerts?.store.onChange((c) => {
      this.snapshots.invalidate(`${c.tenant}\u0000\u0001alerts`);
      this.scheduler.alertChanged(c);
    });
    o.usage?.onChange((c) => {
      this.snapshots.invalidate(`${c.tenant}\u0000\u0001usage`);
      this.scheduler.usageChanged(c);
    });
  }

  start(): void {
    if (this.rateHz > 0) this.scheduler.start();
    this.resumes.start();
  }

  stop(): void {
    this.scheduler.stop();
    this.resumes.stop();
  }

  /** Attached subscriptions. */
  get size(): number {
    return this.count;
  }

  /** Registers the subscription and sends its snapshot, or resumes it. The caller validated limits and the id. */
  subscribe(session: Session, f: SubscribeFrame): Subscription {
    if (f.resume) {
      const r = this.tryResume(session, f);
      if (typeof r !== 'string') return r;
      this.hooks.onResume?.(r, 0, session.kind, session);
      return this.fresh(session, f, { reason: r, resumed: false });
    }
    return this.fresh(session, f);
  }

  private fresh(session: Session, f: SubscribeFrame, snap?: { reason: SnapshotReason; resumed?: false }): Subscription {
    const rateHz = effectiveRate(this.rateHz, f.max_hz);
    const sub: Subscription = {
      id: f.id, session, channel: f.channel, spec: f.window, metric: f.metric, types: new Set(f.types), top: f.top ?? 0, rateHz, seq: 0,
      pending: new Map(), pendingRemove: new Set(), needsSnapshot: false, ring: [], ringBytes: 0, detached: false, lastResyncAt: 0,
      lastDataAt: this.now(), idleSent: false,
    };
    this.attach(session, sub);
    // Join the group, then the snapshot: nothing can be sent between the two (same tick of the event loop), and a top
    // subscription's snapshot is its group's top N. On a paused connection the snapshot waits for the resume (it would
    // only add to a buffer that is already too big).
    this.scheduler.add(sub, rateHz);
    const a = this.backpressure?.admit(session) ?? 'send';
    if (a === 'send') this.sendSnapshot(sub, snap);
    else sub.needsSnapshot = true;
    return sub;
  }

  private attach(session: Session, sub: Subscription): void {
    let mine = this.bySession.get(session);
    if (!mine) this.bySession.set(session, (mine = new Map()));
    mine.set(sub.id, sub);
    this.count++;
  }

  /**
   * The resume decision table (step 5.3). Returns the resumed subscription, or why not:
   *   boot differs                       other_instance
   *   no such detached session (or TTL)  expired
   *   session of another tenant          tenant_mismatch (the detached session is left alone)
   *   no subscription with this id, or another window / metric / types   spec_changed
   *   overflowed while detached          overflow
   *   seq not in the ring, nor the last sent                           gap_too_old
   */
  private tryResume(session: Session, f: SubscribeFrame): Subscription | Exclude<ResumeResult, 'resumed'> {
    const r = f.resume!;
    if (r.boot !== this.boot) return 'other_instance';
    const d = this.resumes.get(r.session);
    if (!d) return 'expired';
    if (d.tenant !== session.tenant) return 'tenant_mismatch';
    const old = d.subs.get(f.id);
    if (!old || old.channel !== f.channel || old.spec !== f.window || old.metric !== f.metric || !sameTypes(old.types, f.types) || old.top !== (f.top ?? 0)) {
      if (old) this.scheduler.forget(this.resumes.take(d, f.id)!);
      return 'spec_changed';
    }
    const reason: Exclude<ResumeResult, 'resumed'> | null = old.needsSnapshot ? 'overflow' : r.seq === old.seq ? null : r.seq > old.seq || !old.ring.some((x) => x.seq === r.seq + 1) ? 'gap_too_old' : null;
    this.resumes.take(d, f.id);
    if (reason) {
      this.scheduler.forget(old);
      return reason;
    }
    // Honored: the same subscription object moves to the new connection (seq, ring, group membership and pending go
    // with it). `resumed`, then the missed frames verbatim, then what changed while detached as one update.
    old.session = session;
    this.attach(session, old);
    session.send({ type: 'resumed', sub: old.id, from: r.seq });
    let replayed = 0;
    for (const x of old.ring) {
      if (x.seq <= r.seq) continue;
      session.sendText(x.text, x.type, { sub: old.id, seq: x.seq });
      replayed++;
    }
    this.hooks.onResume?.('resumed', replayed, session.kind, session);
    this.flushPending(old);
    return old;
  }

  unsubscribe(session: Session, id: string): boolean {
    const sub = this.bySession.get(session)?.get(id);
    if (!sub) return false;
    this.drop(sub);
    this.bySession.get(session)!.delete(id);
    return true;
  }

  /** The connection ended. detach: keep its subscriptions for resume (core/resume.ts); otherwise drop them. */
  removeSession(session: Session, detach = false): void {
    const mine = this.bySession.get(session);
    if (!mine) return;
    this.bySession.delete(session);
    this.count -= mine.size;
    if (detach) this.resumes.detach(session.id, session.tenant, mine);
    else for (const sub of mine.values()) this.scheduler.forget(sub);
  }

  private drop(sub: Subscription): void {
    this.count--;
    this.scheduler.forget(sub);
  }

  /** All subscriptions of a session (backpressure, SSE event ids). */
  subsOf(session: Session): Iterable<Subscription> {
    return this.bySession.get(session)?.values() ?? [];
  }

  sub(session: Session, id: string): Subscription | undefined {
    return this.bySession.get(session)?.get(id);
  }

  /**
   * A client `resync` (step 5.2): a fresh snapshot with the next seq, reason "client". 'limited' when the last one was
   * less than `minIntervalMs` ago (the caller answers `error resync_limited`).
   */
  clientResync(session: Session, id: string, minIntervalMs: number): 'ok' | 'limited' | 'unknown' {
    const sub = this.sub(session, id);
    if (!sub) return 'unknown';
    const now = this.now();
    if (now - sub.lastResyncAt < minIntervalMs) return 'limited';
    sub.lastResyncAt = now;
    sub.pending.clear();
    sub.pendingRemove.clear();
    sub.pendingTop = undefined;
    this.hooks.onResync?.('client');
    const a = this.backpressure?.admit(session) ?? 'send';
    if (a === 'gone') return 'ok';
    if (a === 'queue') {
      sub.needsSnapshot = true;
      sub.snapshotReason = 'client';
      return 'ok';
    }
    sub.needsSnapshot = false;
    this.sendSnapshot(sub, { reason: 'client' });
    return 'ok';
  }

  /** The connection is below LOW again (step 4): one frame per subscription with what it missed. */
  resume(session: Session): void {
    for (const sub of this.subsOf(session)) {
      if (session.closed) return;
      this.flushPending(sub);
    }
  }

  /** Pending state as one update, or the deferred snapshot (after a server `resync` when it overflowed). */
  private flushPending(sub: Subscription): void {
    if (sub.needsSnapshot) {
      const reason = sub.snapshotReason;
      sub.needsSnapshot = false;
      sub.snapshotReason = undefined;
      sub.pending.clear();
      sub.pendingRemove.clear();
      sub.pendingTop = undefined;
      if (sub.seq > 0 && reason === 'overflow') this.sendResync(sub, 'overflow');
      this.sendSnapshot(sub, reason && sub.seq > 0 ? { reason } : undefined);
    } else if (sub.pending.size || sub.pendingRemove.size || sub.pendingTop) {
      const data = [...sub.pending.values()];
      const remove = [...sub.pendingRemove];
      const top = sub.pendingTop;
      sub.pending.clear();
      sub.pendingRemove.clear();
      sub.pendingTop = undefined;
      const max = this.maxCellsPerFrame;
      if (data.length <= max) return this.writeUpdate(sub, new UpdatePayload(data, remove, top));
      // bounded frames, back to back (the client applies them in seq order); removes and top go with the first
      data.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
      for (let i = 0; i < data.length && !sub.session.closed; i += max) {
        this.writeUpdate(sub, i === 0 ? new UpdatePayload(data.slice(0, max), remove, top) : new UpdatePayload(data.slice(i, i + max), []));
      }
    }
  }

  /** An update from the scheduler: sent now, or merged into the pending state of a paused or detached subscription. */
  sendUpdate(sub: Subscription, data: WireItem[], remove: string[], top?: string[], payload?: UpdatePayload): void {
    if (sub.detached) return this.queue(sub, data, remove, top);
    const a = this.backpressure?.admit(sub.session) ?? 'send';
    if (a === 'gone') return;
    if (a === 'queue') return this.queue(sub, data, remove, top);
    this.writeUpdate(sub, payload ?? new UpdatePayload(data, remove, top));
  }

  queue(sub: Subscription, data: WireItem[], remove: string[], top?: string[]): void {
    if (mergePending(sub, data, remove, this.pendingMaxCells, top)) this.hooks.onPendingOverflow?.();
  }

  private sendSnapshot(sub: Subscription, extra?: { reason?: SnapshotReason; resumed?: false }): void {
    const t0 = performance.now();
    const tenant = sub.session.tenant;
    const hook = this.hooks.onSerialize;
    let text: string;
    let cells: number;
    if (sub.channel === 'alerts') {
      const recentMs = this.alerts?.recentMs ?? 0;
      const view = this.snapshots.get(`${tenant}\u0000\u0001alerts`, String(recentMs), () => this.alerts?.store.snapshot(tenant, this.now(), recentMs) ?? [], hook);
      cells = view.cells;
      sub.seq++;
      text = spliceJson({ type: 'snapshot', sub: sub.id, seq: sub.seq, ts: this.now(), channel: 'alerts', rate_hz: sub.rateHz, recent_ms: recentMs }, 'data', view.json, this.snapshotTail(extra));
    } else if (sub.channel === 'usage') {
      const windowS = this.usage?.windowS ?? 0;
      const view = this.snapshots.get(`${tenant}\u0000\u0001usage`, '', () => this.usage?.snapshot(tenant) ?? [], hook);
      cells = view.cells;
      sub.seq++;
      text = spliceJson({ type: 'snapshot', sub: sub.id, seq: sub.seq, ts: this.now(), channel: 'usage', rate_hz: sub.rateHz, window_s: windowS }, 'data', view.json, this.snapshotTail(extra));
    } else {
      let view: { json: string; cells: number };
      let top: string[] | undefined;
      const route = `${tenant}\u0000${sub.spec}`;
      if (sub.top > 0) {
        top = [...(this.scheduler.groupOfSub(sub)?.lastTop ?? [])];
        view = this.snapshots.get(route, `${sub.metric}\u0000top\u0000${top.join('\u0001')}`, () => topSnapshot(this.store, tenant, sub.spec, sub.metric, top!), hook);
      } else {
        const types = [...sub.types].sort();
        view = this.snapshots.get(
          route,
          `${sub.metric}\u0000${types.join('\u0001')}`,
          () => {
            const data = [];
            for (const type of types) for (const c of this.store.cellsOf(tenant, sub.spec, type)) data.push(toWire(c, sub.metric));
            return data;
          },
          hook,
        );
      }
      cells = view.cells;
      sub.seq++;
      const tail: Record<string, unknown> = { truncated: this.store.truncated(tenant, sub.spec) };
      if (top) tail.top = top;
      text = spliceJson({ type: 'snapshot', sub: sub.id, seq: sub.seq, ts: this.now(), window: sub.spec, metric: sub.metric, rate_hz: sub.rateHz }, 'data', view.json, { ...tail, ...this.snapshotTail(extra) });
    }
    this.emit(sub, 'snapshot', text, Buffer.byteLength(text));
    this.hooks.onSnapshot?.({ cells, ms: performance.now() - t0 });
  }

  private snapshotTail(extra?: { reason?: SnapshotReason; resumed?: false }): Record<string, unknown> {
    const t: Record<string, unknown> = {};
    if (extra?.reason) t.reason = extra.reason;
    if (extra?.resumed === false) t.resumed = false;
    return t;
  }

  private sendResync(sub: Subscription, reason: SnapshotReason): void {
    sub.seq++;
    const text = JSON.stringify({ type: 'resync', sub: sub.id, seq: sub.seq, ts: this.now(), reason });
    this.emit(sub, 'resync', text, Buffer.byteLength(text));
    this.hooks.onResync?.(reason);
  }

  private writeUpdate(sub: Subscription, p: UpdatePayload): void {
    if (sub.session.closed) return;
    sub.seq++;
    const f = updateFrame(sub.id, sub.seq, this.now(), p, this.hooks.onSerialize);
    const bytes = this.emit(sub, 'update', f.text, f.bytes);
    this.hooks.onUpdate?.(sub, bytes);
  }

  /**
   * Step 6: `idle` once to every attached subscription that has had no data frame for `idleMs` and nothing pending.
   * The caller only calls this while the pipeline is live (quiet = the tenant has no new events). Returns how many.
   */
  sendIdle(now: number, idleMs: number): number {
    let n = 0;
    for (const mine of this.bySession.values()) {
      for (const sub of mine.values()) {
        if (sub.idleSent || sub.session.closed || sub.needsSnapshot || sub.pending.size || sub.pendingRemove.size) continue;
        if (now - sub.lastDataAt < idleMs) continue;
        sub.idleSent = true;
        sub.session.send({ type: 'idle', sub: sub.id, since: sub.lastDataAt, ts: now });
        n++;
      }
    }
    return n;
  }

  /** Send an already serialized frame and keep it in the ring (oldest dropped beyond GW_RESUME_FRAMES or the byte cap). */
  private emit(sub: Subscription, type: string, text: string, n: number): number {
    if (type !== 'resync') {
      sub.lastDataAt = this.now();
      sub.idleSent = false;
    }
    const bytes = sub.session.sendText(text, type, undefined, n);
    const cfg = this.resumes.cfg;
    if (cfg.enabled) {
      sub.ring.push({ seq: sub.seq, type, text, bytes: n });
      sub.ringBytes += n;
      while (sub.ring.length > cfg.frames || (sub.ringBytes > cfg.ringBytes && sub.ring.length > 1)) sub.ringBytes -= sub.ring.shift()!.bytes;
    }
    return bytes;
  }
}

function sameTypes(a: Set<string>, b: string[]): boolean {
  return a.size === b.length && b.every((t) => a.has(t));
}
