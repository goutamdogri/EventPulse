// Subscriptions, the subscription index and the snapshot (plan steps 2.4 and 3). Transport-neutral: WS and SSE
// subscriptions go through the same functions, so both deliver the same frames.
//
//   subscribe    register + snapshot: every retained cell of every type in the filter, projected to the metric; then
//                the subscription joins its group in the GroupScheduler (core/scheduler.ts), which sends the updates
//   change       a CellChange from the store goes to the scheduler, which routes it to the groups of that
//                (tenant, spec) whose filter has the type
//   unsubscribe  / session end: out of the index and the scheduler
//
// The tenant of a subscription is its session's (the ticket's). There is no other input to the routing key.

import type { Metric, SubscribeFrame, WireCell } from '@eventpulse/realtime-protocol';
import type { SeriesStore } from '../state/series-store.js';
import type { Backpressure } from './backpressure.js';
import { GroupScheduler, effectiveRate, toWire } from './scheduler.js';
import type { SchedulerHooks } from './scheduler.js';
import type { Session } from './session.js';

export { toWire };

export interface Subscription {
  id: string;
  session: Session;
  channel: 'aggregates';
  spec: string;
  metric: Metric;
  types: Set<string>;
  /** Update frames per second at most (the client's max_hz clamped to the server's; 0 = every change). */
  rateHz: number;
  /** Frames sent for this subscription (snapshot = 1). */
  seq: number;
  /** While the connection is paused (step 4): latest cell per key, and keys removed, since the last frame sent. */
  pending: Map<string, WireCell>;
  pendingRemove: Set<string>;
  /** The next frame must be a snapshot: subscribed while paused, or the pending map overflowed. */
  needsSnapshot: boolean;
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

export class SubscriptionIndex {
  /** tenant \0 spec -> subscriptions */
  private readonly bySession = new Map<Session, Map<string, Subscription>>();
  private count = 0;
  readonly scheduler: GroupScheduler;
  readonly rateHz: number;
  /** Set by the gateway; null = always send (unit tests of the index alone). */
  backpressure: Backpressure | null = null;

  /** throttle null = no throttle (every change sent at once), as GW_RATE_HZ=0. */
  constructor(
    private readonly store: SeriesStore,
    throttle: ThrottleConfig | null,
    private readonly hooks: { onSnapshot?: (s: SnapshotStats) => void; onUpdate?: (sub: Subscription, frameBytes: number) => void } = {},
  ) {
    this.rateHz = throttle?.rateHz ?? 0;
    this.scheduler = new GroupScheduler((sub, data, remove) => this.sendUpdate(sub, data, remove), {
      tickMs: throttle?.tickMs ?? 25,
      now: throttle?.now,
      random: throttle?.random,
      hooks: throttle?.hooks,
    });
    store.onChange((c) => this.scheduler.changed(c));
  }

  start(): void {
    if (this.rateHz > 0) this.scheduler.start();
  }

  stop(): void {
    this.scheduler.stop();
  }

  get size(): number {
    return this.count;
  }

  /** Registers the subscription and sends its snapshot. The caller validated limits and the id. */
  subscribe(session: Session, f: SubscribeFrame): Subscription {
    const rateHz = effectiveRate(this.rateHz, f.max_hz);
    const sub: Subscription = { id: f.id, session, channel: 'aggregates', spec: f.window, metric: f.metric, types: new Set(f.types), rateHz, seq: 0, pending: new Map(), pendingRemove: new Set(), needsSnapshot: false };
    let mine = this.bySession.get(session);
    if (!mine) this.bySession.set(session, (mine = new Map()));
    mine.set(sub.id, sub);
    this.count++;
    // Snapshot first, then join the group: nothing can be sent between the two (same tick of the event loop). On a
    // paused connection the snapshot waits for the resume (it would only add to a buffer that is already too big).
    const a = this.backpressure?.admit(session) ?? 'send';
    if (a === 'send') this.sendSnapshot(sub);
    else sub.needsSnapshot = true;
    this.scheduler.add(sub, rateHz);
    return sub;
  }

  unsubscribe(session: Session, id: string): boolean {
    const sub = this.bySession.get(session)?.get(id);
    if (!sub) return false;
    this.drop(sub);
    this.bySession.get(session)!.delete(id);
    return true;
  }

  removeSession(session: Session): void {
    const mine = this.bySession.get(session);
    if (!mine) return;
    for (const sub of mine.values()) this.drop(sub);
    this.bySession.delete(session);
  }

  private drop(sub: Subscription): void {
    this.count--;
    this.scheduler.forget(sub);
  }

  private sendSnapshot(sub: Subscription): void {
    const t0 = performance.now();
    const data: WireCell[] = [];
    for (const type of [...sub.types].sort()) for (const c of this.store.cellsOf(sub.session.tenant, sub.spec, type)) data.push(toWire(c, sub.metric));
    sub.seq++;
    sub.session.send({ type: 'snapshot', sub: sub.id, seq: sub.seq, window: sub.spec, metric: sub.metric, rate_hz: sub.rateHz, data, truncated: this.store.truncated(sub.session.tenant, sub.spec) });
    this.hooks.onSnapshot?.({ cells: data.length, ms: performance.now() - t0 });
  }

  /** All subscriptions of a session (backpressure). */
  subsOf(session: Session): Iterable<Subscription> {
    return this.bySession.get(session)?.values() ?? [];
  }

  /** The connection is below LOW again: one frame per subscription with what it missed (or its deferred snapshot). */
  resume(session: Session): void {
    for (const sub of this.subsOf(session)) {
      if (session.closed) return;
      if (sub.needsSnapshot) {
        sub.needsSnapshot = false;
        sub.pending.clear();
        sub.pendingRemove.clear();
        this.sendSnapshot(sub);
      } else if (sub.pending.size || sub.pendingRemove.size) {
        const data = [...sub.pending.values()];
        const remove = [...sub.pendingRemove];
        sub.pending.clear();
        sub.pendingRemove.clear();
        this.writeUpdate(sub, data, remove);
      }
    }
  }

  /** An update from the scheduler: sent now, or merged into the pending state of a paused connection. */
  sendUpdate(sub: Subscription, data: WireCell[], remove: string[]): void {
    const a = this.backpressure?.admit(sub.session) ?? 'send';
    if (a === 'gone') return;
    if (a === 'queue') return this.backpressure!.queue(sub, data, remove);
    this.writeUpdate(sub, data, remove);
  }

  private writeUpdate(sub: Subscription, data: WireCell[], remove: string[]): void {
    if (sub.session.closed) return;
    sub.seq++;
    const frame: Record<string, unknown> = { type: 'update', sub: sub.id, seq: sub.seq, data };
    if (remove.length) frame.remove = remove;
    const bytes = sub.session.send(frame);
    this.hooks.onUpdate?.(sub, bytes);
  }
}
