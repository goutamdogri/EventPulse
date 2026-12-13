// Throttling and per-key conflation (S9-F2, plan step 3).
//
//   Group     subscriptions with the same canonical key (tenant, channel, spec, metric, sorted types, rate) share one
//             group: one dirty map, one schedule. 1,000 dashboards of the same tenant on the same view cost one map
//             and one frame build, not 1,000. Members keep their own seq.
//   dirty     Map<cellKey, Cell>: latest wins per key. A change of a window that is already dirty overwrites it before
//             it is ever sent (counted as conflated). Store cells are updated in place and only by a higher version,
//             so the map always holds the newest value; a different cell object with a lower version is refused.
//   removed   keys that fell out of retention since the last frame; a key that comes back is taken out of it.
//   wheel     one setInterval at tickMs. Only dirty groups are scheduled: at the first slot of their phase grid
//             (phase + k x period, phase random in [0, period)) that is not before now and after their last slot.
//             Groups spread over the period instead of all firing on the same tick; idle groups cost nothing.
//             A tick that runs late fires every due group once; none runs twice to "catch up".
//   rate 0    no throttle: every change is sent at once (GW_RATE_HZ=0, dev/experiments only).
//
// A new member gets its snapshot from the store and then the group's next frames. The pending dirty map may hold cells
// the snapshot already has (sent again, same value) or removes of keys the snapshot never had (a no-op for a client).
//
// Step 7: a `top` group (types ["*"]) takes every type's change and `__total__`'s, and builds its frame with
// flushTop() (core/top.ts): the top N, `__other__`, and top_changed when the membership moves. An `alerts` group is
// routed by tenant alone; its dirty map holds the latest state per rule (null = the rule was deleted).
//
// Step 10: a `usage` group is routed by tenant alone too, with the same keyed dirty map: one new second per sample
// from the UsageStore, null for the seconds that left the window.
//
// Step 9: a flush serializes its frame body once (wire.ts UpdatePayload) for all members. A plain aggregates group
// with more dirty cells than `maxCellsPerFrame` (GW_MAX_CELLS_PER_FRAME) sends the first ones in key order and keeps
// the rest dirty for its next slot: frames stay bounded, the rate stays the group's rate, latest-wins still holds (a
// newer value of a held key replaces it) and members' seq stay contiguous. Removes go with the first part. Top and
// alerts frames are bounded by N and the rule count and are not split.

import type { Metric, WireAlert, WireCell, WireUsage } from '@eventpulse/realtime-protocol';
import type { AlertChange } from '../state/alert-store.js';
import type { Cell, CellChange, SeriesStore } from '../state/series-store.js';
import type { UsageChange } from '../state/usage-store.js';
import { cellKey } from '../state/series-store.js';
import type { Subscription } from './subscriptions.js';
import { flushTop, rankTop, toWireCell } from './top.js';
import { UpdatePayload } from './wire.js';

export const toWire = toWireCell;

/** What a subscription's frames carry: aggregate cells, alerts or usage seconds (all replace by `key`). */
export type WireItem = WireCell | WireAlert | WireUsage;

export type ChannelName = 'aggregates' | 'alerts' | 'usage';

export const MIN_RATE_HZ = 0.2;

/** The rate a subscription gets: the client's max_hz clamped to [MIN_RATE_HZ, server max]; 0 = unthrottled server. */
export function effectiveRate(serverHz: number, requested: number | undefined): number {
  if (serverHz === 0) return 0;
  if (requested === undefined) return serverHz;
  return Math.min(serverHz, Math.max(MIN_RATE_HZ, requested));
}

export interface SchedulerHooks {
  /** A cell change routed to a group. */
  onIn?(): void;
  /** A dirty key overwritten before it was sent. */
  onConflated?(): void;
  /**
   * One update frame handed to one member: its cell count, the time since that member's previous update, and the
   * send delay (from the start of the tick, or of the flush when unthrottled, to this member's send: isolation, step 4).
   */
  onSent?(cells: number, sinceLastMs: number | null, delayMs: number): void;
  onTick?(ms: number, overrun: boolean): void;
}

export interface SchedulerOptions {
  /** Unused when every group's rate is 0. */
  tickMs: number;
  now?: () => number;
  random?: () => number;
  hooks?: SchedulerHooks;
  /** Step 7: the store, for top groups (ranking, `__other__`). */
  store?: SeriesStore;
  /** Step 9: most cells in one update frame of a plain aggregates group (the rest waits for the next slot). */
  maxCellsPerFrame?: number;
}

/** `top` set: the top N of a top group changed (the new list). `payload`: the same, serialized once for all members. */
type Send = (sub: Subscription, data: WireItem[], remove: string[], top: string[] | undefined, payload: UpdatePayload) => void;

export class Group {
  readonly members = new Set<Subscription>();
  readonly dirty = new Map<string, Cell>();
  readonly removed = new Set<string>();
  /** alerts and usage groups: latest item per key since the last frame (rule id, second); null = removed. */
  readonly keyedDirty = new Map<string, WireItem | null>();
  /** top groups: the top N as last sent (members' snapshots use it too). */
  lastTop: string[] = [];
  /** Due time on the phase grid of the next frame; null while not scheduled. */
  due: number | null = null;
  /** Grid slot of the last frame (no two frames on one slot). */
  lastSlot = -Infinity;
  readonly period: number;

  constructor(
    readonly key: string,
    readonly tenant: string,
    readonly spec: string,
    readonly metric: Metric,
    readonly types: ReadonlySet<string>,
    readonly rate: number,
    readonly phase: number,
    readonly channel: ChannelName = 'aggregates',
    /** 0 = not a top group */
    readonly top = 0,
  ) {
    this.period = rate > 0 ? 1000 / rate : 0;
  }

  /** The first grid slot not before `now` and after the last one. */
  nextSlot(now: number): number {
    const from = Math.max(now, this.lastSlot + this.period * 0.5);
    const k = Math.ceil((from - this.phase) / this.period);
    return this.phase + k * this.period;
  }
}

export const groupKey = (tenant: string, channel: string, spec: string, metric: string, types: Iterable<string>, rate: number, top = 0) =>
  [tenant, channel, spec, metric, [...types].sort().join('\u0001'), String(rate), String(top)].join('\u0000');

/** The routing key of a group: (tenant, spec) for aggregates, the tenant for alerts and usage. */
export const routeKey = (tenant: string, channel: string, spec: string) => (channel === 'aggregates' ? `${tenant}\u0000${spec}` : `${tenant}\u0000\u0001${channel}`);
const USAGE_SUFFIX = '\u0000\u0001usage';

export class GroupScheduler {
  private readonly groups = new Map<string, Group>();
  /** tenant \0 spec -> groups: the only routing input of a change. */
  private readonly byTenantSpec = new Map<string, Set<Group>>();
  private readonly groupOf = new Map<Subscription, Group>();
  private readonly lastSentAt = new Map<Subscription, number>();
  /** tick number -> groups due on it */
  private readonly wheel = new Map<number, Set<Group>>();
  private lastTick: number;
  private timer: NodeJS.Timeout | null = null;
  /** performance.now() at the start of the running tick (null outside a tick). */
  private tickStart: number | null = null;
  private readonly now: () => number;
  private readonly random: () => number;
  private readonly hooks: SchedulerHooks;

  constructor(
    private readonly send: Send,
    private readonly o: SchedulerOptions,
  ) {
    this.now = o.now ?? Date.now;
    this.random = o.random ?? Math.random;
    this.hooks = o.hooks ?? {};
    this.lastTick = Math.floor(this.now() / o.tickMs);
  }

  get groupCount(): number {
    return this.groups.size;
  }

  groupOfSub(sub: Subscription): Group | undefined {
    return this.groupOf.get(sub);
  }

  start(): void {
    if (this.timer) return;
    this.lastTick = Math.floor(this.now() / this.o.tickMs);
    this.timer = setInterval(() => this.tick(), this.o.tickMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  add(sub: Subscription, rate: number): Group {
    const key = groupKey(sub.session.tenant, sub.channel, sub.spec, sub.metric, sub.types, rate, sub.top);
    let g = this.groups.get(key);
    if (!g) {
      g = new Group(key, sub.session.tenant, sub.spec, sub.metric, sub.types, rate, rate > 0 ? this.random() * (1000 / rate) : 0, sub.channel, sub.top);
      if (g.top > 0 && this.o.store) g.lastTop = rankTop(this.o.store, g.tenant, g.spec, g.metric, g.top);
      this.groups.set(key, g);
      const tk = routeKey(g.tenant, g.channel, g.spec);
      let set = this.byTenantSpec.get(tk);
      if (!set) this.byTenantSpec.set(tk, (set = new Set()));
      set.add(g);
    }
    g.members.add(sub);
    this.groupOf.set(sub, g);
    return g;
  }

  forget(sub: Subscription): void {
    const g = this.groupOf.get(sub);
    this.groupOf.delete(sub);
    this.lastSentAt.delete(sub);
    if (!g) return;
    g.members.delete(sub);
    if (g.members.size > 0) return;
    this.groups.delete(g.key);
    const tk = routeKey(g.tenant, g.channel, g.spec);
    const set = this.byTenantSpec.get(tk);
    set?.delete(g);
    if (set?.size === 0) this.byTenantSpec.delete(tk);
    if (g.due !== null) this.wheel.get(this.tickOf(g.due))?.delete(g);
    g.due = null;
  }

  changed(c: CellChange): void {
    const set = this.byTenantSpec.get(`${c.tenant}\u0000${c.spec}`);
    if (!set) return;
    const key = cellKey(c.type, c.cell.start);
    for (const g of set) {
      if (g.top === 0 && !g.types.has(c.type)) continue;
      this.hooks.onIn?.();
      for (const start of c.removed) {
        const rk = cellKey(c.type, start);
        g.dirty.delete(rk);
        g.removed.add(rk);
      }
      const prev = g.dirty.get(key);
      if (prev) {
        this.hooks.onConflated?.();
        if (prev !== c.cell && prev.version > c.cell.version) continue;
      }
      g.dirty.set(key, c.cell);
      g.removed.delete(key);
      if (g.rate === 0) this.flush(g);
      else this.schedule(g);
    }
  }

  /** Step 7: one rule's alert changed (or was deleted): to every alerts group of the tenant, latest per rule. */
  alertChanged(c: AlertChange): void {
    const set = this.byTenantSpec.get(routeKey(c.tenant, 'alerts', ''));
    if (!set) return;
    for (const g of set) {
      this.hooks.onIn?.();
      if (g.keyedDirty.has(c.ruleId)) this.hooks.onConflated?.();
      g.keyedDirty.set(c.ruleId, c.alert);
      if (g.rate === 0) this.flush(g);
      else this.schedule(g);
    }
  }

  /** Step 10: a new second of a tenant's usage (and the seconds that left the window): to every usage group of it. */
  usageChanged(c: UsageChange): void {
    const set = this.byTenantSpec.get(routeKey(c.tenant, 'usage', ''));
    if (!set) return;
    for (const g of set) {
      this.hooks.onIn?.();
      for (const k of c.removed) g.keyedDirty.set(k, null);
      if (c.sample) g.keyedDirty.set(c.sample.key, c.sample);
      if (g.rate === 0) this.flush(g);
      else this.schedule(g);
    }
  }

  /** Step 10: tenants with a usage group (members attached, or detached for resume): what the usage poller reads. */
  *usageTenants(): IterableIterator<string> {
    for (const [k, set] of this.byTenantSpec) if (set.size > 0 && k.endsWith(USAGE_SUFFIX)) yield k.slice(0, -USAGE_SUFFIX.length);
  }

  private tickOf(ms: number): number {
    return Math.ceil(ms / this.o.tickMs);
  }

  private schedule(g: Group): void {
    if (g.due !== null) return;
    g.due = g.nextSlot(this.now());
    const t = Math.max(this.tickOf(g.due), this.lastTick + 1);
    let b = this.wheel.get(t);
    if (!b) this.wheel.set(t, (b = new Set()));
    b.add(g);
  }

  /** Runs every bucket up to the current tick (all of them once, when the timer was late). */
  tick(): void {
    const t0 = performance.now();
    this.tickStart = t0;
    const now = this.now();
    const current = Math.floor(now / this.o.tickMs);
    for (let t = this.lastTick + 1; t <= current; t++) {
      const b = this.wheel.get(t);
      if (!b) continue;
      this.wheel.delete(t);
      for (const g of b) {
        g.lastSlot = g.due!;
        g.due = null;
        this.flush(g);
      }
    }
    // Far behind (a stalled loop): skip empty ticks instead of walking them one by one next time.
    this.lastTick = current;
    this.tickStart = null;
    const ms = performance.now() - t0;
    this.hooks.onTick?.(ms, ms > this.o.tickMs);
  }

  /** One frame from the group's dirty state, to every member; then the state is clear. */
  private flush(g: Group): void {
    let data: WireItem[] = [];
    let remove: string[] = [];
    let top: string[] | undefined;
    if (g.channel !== 'aggregates') {
      if (g.keyedDirty.size === 0) return;
      for (const [rule, a] of g.keyedDirty) {
        if (a) data.push(a);
        else remove.push(rule);
      }
      g.keyedDirty.clear();
    } else {
      if (g.dirty.size === 0 && g.removed.size === 0) return;
      const max = this.o.maxCellsPerFrame ?? Infinity;
      if (g.top > 0 && this.o.store) {
        ({ data, remove, top } = flushTop(this.o.store, g));
        g.dirty.clear();
      } else if (g.dirty.size > max) {
        // first `max` keys in key order now, the rest at the next slot
        for (const k of [...g.dirty.keys()].sort().slice(0, max)) {
          data.push(toWire(g.dirty.get(k)!, g.metric));
          g.dirty.delete(k);
        }
        remove = [...g.removed];
      } else {
        for (const c of g.dirty.values()) data.push(toWire(c, g.metric));
        remove = [...g.removed];
        g.dirty.clear();
      }
      g.removed.clear();
      if (data.length === 0 && remove.length === 0 && !top) return; // e.g. only types outside the top changed
    }
    const payload = new UpdatePayload(data, remove, top);
    const now = this.now();
    const start = this.tickStart ?? performance.now();
    for (const sub of g.members) {
      const last = this.lastSentAt.get(sub);
      this.send(sub, data, remove, top, payload);
      this.lastSentAt.set(sub, now);
      this.hooks.onSent?.(data.length, last === undefined ? null : now - last, performance.now() - start);
    }
    // a split frame: the rest at the next slot (at once when unthrottled), unless the group is gone
    if (g.channel === 'aggregates' && g.dirty.size > 0 && this.groups.get(g.key) === g) {
      if (g.rate === 0) this.flush(g);
      else this.schedule(g);
    }
  }
}
