// Subscriptions, the subscription index and the frames built from the store (plan step 2.4). Transport-neutral: WS
// and SSE subscriptions go through the same functions, so both deliver the same frames.
//
//   subscribe    register + snapshot: every retained cell of every type in the filter, projected to the metric
//   change       a CellChange from the store reaches only the subscriptions of that (tenant, spec) whose filter has
//                the type; the Scheduler decides when the update goes out (immediate here, throttled in step 3)
//   unsubscribe  / session end: out of the index
//
// The tenant of a subscription is its session's (the ticket's). There is no other input to the index key.

import type { Metric, SubscribeFrame, WireCell } from '@eventpulse/realtime-protocol';
import type { Cell, CellChange, SeriesStore } from '../state/series-store.js';
import { cellKey, project } from '../state/series-store.js';
import type { Session } from './session.js';

export interface Subscription {
  id: string;
  session: Session;
  channel: 'aggregates';
  spec: string;
  metric: Metric;
  types: Set<string>;
  /** Frames sent for this subscription (snapshot = 1). */
  seq: number;
}

export const toWire = (c: Cell, metric: Metric): WireCell => ({ key: cellKey(c.type, c.start), t: c.type, ws: c.start, v: project(c.merged, metric), f: c.final });

/** When an update goes out. Step 3 replaces ImmediateScheduler with the throttled, conflating one. */
export interface Scheduler {
  markDirty(sub: Subscription, key: string, cell: Cell): void;
  markRemoved(sub: Subscription, key: string): void;
  /** The subscription is gone: drop anything pending for it. */
  forget(sub: Subscription): void;
}

/** Sends one update per change (step 2). */
export class ImmediateScheduler implements Scheduler {
  constructor(private readonly send: (sub: Subscription, data: WireCell[], remove: string[]) => void) {}
  markDirty(sub: Subscription, _key: string, cell: Cell): void {
    this.send(sub, [toWire(cell, sub.metric)], []);
  }
  markRemoved(sub: Subscription, key: string): void {
    this.send(sub, [], [key]);
  }
  forget(): void {}
}

export interface SnapshotStats {
  cells: number;
  ms: number;
}

export class SubscriptionIndex {
  /** tenant \0 spec -> subscriptions */
  private readonly byTenantSpec = new Map<string, Set<Subscription>>();
  private readonly bySession = new Map<Session, Map<string, Subscription>>();
  scheduler: Scheduler;

  constructor(
    private readonly store: SeriesStore,
    scheduler: Scheduler | null,
    private readonly hooks: { onSnapshot?: (s: SnapshotStats) => void; onUpdate?: (sub: Subscription, frameBytes: number) => void } = {},
  ) {
    this.scheduler = scheduler ?? new ImmediateScheduler((sub, data, remove) => this.sendUpdate(sub, data, remove));
    store.onChange((c) => this.changed(c));
  }

  get size(): number {
    let n = 0;
    for (const s of this.byTenantSpec.values()) n += s.size;
    return n;
  }

  /** Registers the subscription and sends its snapshot. The caller validated limits and the id. */
  subscribe(session: Session, f: SubscribeFrame): Subscription {
    const sub: Subscription = { id: f.id, session, channel: 'aggregates', spec: f.window, metric: f.metric, types: new Set(f.types), seq: 0 };
    const k = `${session.tenant}\u0000${sub.spec}`;
    let set = this.byTenantSpec.get(k);
    if (!set) this.byTenantSpec.set(k, (set = new Set()));
    set.add(sub);
    let mine = this.bySession.get(session);
    if (!mine) this.bySession.set(session, (mine = new Map()));
    mine.set(sub.id, sub);
    this.sendSnapshot(sub);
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
    const k = `${sub.session.tenant}\u0000${sub.spec}`;
    const set = this.byTenantSpec.get(k);
    set?.delete(sub);
    if (set && set.size === 0) this.byTenantSpec.delete(k);
    this.scheduler.forget(sub);
  }

  private changed(c: CellChange): void {
    const set = this.byTenantSpec.get(`${c.tenant}\u0000${c.spec}`);
    if (!set) return;
    const key = cellKey(c.type, c.cell.start);
    for (const sub of set) {
      if (!sub.types.has(c.type)) continue;
      for (const start of c.removed) this.scheduler.markRemoved(sub, cellKey(c.type, start));
      this.scheduler.markDirty(sub, key, c.cell);
    }
  }

  private sendSnapshot(sub: Subscription): void {
    const t0 = performance.now();
    const data: WireCell[] = [];
    for (const type of [...sub.types].sort()) for (const c of this.store.cellsOf(sub.session.tenant, sub.spec, type)) data.push(toWire(c, sub.metric));
    sub.seq++;
    sub.session.send({ type: 'snapshot', sub: sub.id, seq: sub.seq, window: sub.spec, metric: sub.metric, data, truncated: this.store.truncated(sub.session.tenant, sub.spec) });
    this.hooks.onSnapshot?.({ cells: data.length, ms: performance.now() - t0 });
  }

  /** Builds and sends an update frame (schedulers call this). */
  sendUpdate(sub: Subscription, data: WireCell[], remove: string[]): void {
    if (sub.session.closed) return;
    sub.seq++;
    const frame: Record<string, unknown> = { type: 'update', sub: sub.id, seq: sub.seq, data };
    if (remove.length) frame.remove = remove;
    const bytes = sub.session.send(frame);
    this.hooks.onUpdate?.(sub, bytes);
  }
}
