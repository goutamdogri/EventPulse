// RingRedis (Stage 6, step 5a, S6-F5): client-side sharding of Redis with the hash ring (packages/hashring).
//
// One ioredis client per node, connected as soon as the node is in the membership (`eager`, default): the hot profile
// has no offline queue, so a client created on first use would fail the first requests while it connects. A key goes to the WRITE owner of its routing key
// (routingKeyOf: the {tag} for limiter keys, the key minus ver:/lock: for cache keys). Draining nodes stay on the
// read ring only (VersionedRing), so their keys are found but no longer written there.
//
// A membership change (applyMembership) swaps the ring atomically: the new VersionedRing is built and checked first
// (every node needs an address), then one assignment publishes it. The old ring is kept for `dualReadWindowMs`
// (the reshard window); what happens to state on a moved key depends on the strategy:
//
//   immediate   nothing is read from the old owner. A moved tenant starts with a full bucket (at most one extra
//               burst); a moved cache key is a miss (origin load, bounded by single-flight and the origin cap).
//   dual-read   (default) prepareWrite moves the limiter keys from the old owner on the tenant's first touch in
//               this process (take on the old node + restore on the new one, see move.ts); the cache reads the old
//               owner on a miss (previousFor) and adopts the entry.
//   drain       dual-read for live traffic, plus the drain mover (drain.ts) walking a draining node until empty.
//
// Invalidations go to every owner of the window (ownersFor), whatever the strategy.
//
// Two windows never stack: a second change inside the window replaces the previous ring with the one being left;
// state that is two epochs behind is not looked for (the runbook spaces changes by the window).
import { VersionedRing, validateMembership } from '@eventpulse/hashring';
import type { Membership } from '@eventpulse/hashring';
import { closeRedis, createRedis, routingKeyOf } from '@eventpulse/redis';
import type { Redis, RedisConfig, RedisMetrics, RedisProfile, RedisRouter, RoutedClient } from '@eventpulse/redis';
import type { RingMetrics } from './metrics.js';
import { moveKeys } from './move.js';

export const RESHARD_STRATEGIES = ['immediate', 'dual-read', 'drain'] as const;
export type ReshardStrategy = (typeof RESHARD_STRATEGIES)[number];

export type ApplyResult = 'applied' | 'same' | 'stale' | 'conflict';

export class RingConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RingConfigError';
  }
}

export interface RingRedisOptions {
  ringId: string;
  membership: Membership;
  /** The connection of a node (its address from the rings file); throws for an unknown node. */
  nodeConfig: (node: string) => RedisConfig;
  /** hot for the limiter and the cache (a request waits on them). */
  profile: RedisProfile;
  /** Client label prefix in ep_redis_* metrics: <clientName>-<node>. */
  clientName: string;
  strategy?: ReshardStrategy;
  /** How long the previous ring is kept after a change (default 60 s). */
  dualReadWindowMs?: number;
  metrics?: RingMetrics;
  redisMetrics?: RedisMetrics;
  /** Tests: build the client of a node yourself. */
  createClient?: (node: string, cfg: RedisConfig) => Redis;
  clock?: () => number;
  log?: (line: string) => void;
  /** Tenants remembered as already moved in this window (bounded memory); default 200 000. */
  memoMax?: number;
  /** Connect every node of a membership when it is applied (default true); false = on first use (a disabled limiter). */
  eager?: boolean;
}

interface Window {
  ring: VersionedRing;
  until: number;
}

export class RingRedis implements RedisRouter {
  readonly name: string;
  readonly strategy: ReshardStrategy;
  readonly windowMs: number;
  private cur: VersionedRing;
  private prev: Window | null = null;
  private draining: string[];
  private readonly clients = new Map<string, Redis>();
  private readonly clock: () => number;
  /** routing keys whose state this process already moved (or found nothing to move) in the current window */
  private readonly moved = new Set<string>();
  private readonly inflight = new Map<string, Promise<void>>();
  private windowTimer?: NodeJS.Timeout;
  private closed = false;

  constructor(private readonly o: RingRedisOptions) {
    this.name = o.ringId;
    this.strategy = o.strategy ?? 'dual-read';
    if (!(RESHARD_STRATEGIES as readonly string[]).includes(this.strategy)) throw new RingConfigError(`strategy: ${RESHARD_STRATEGIES.join(' | ')}, got "${this.strategy}"`);
    this.windowMs = o.dualReadWindowMs ?? 60_000;
    this.clock = o.clock ?? Date.now;
    this.cur = this.build(o.membership);
    this.draining = drainingOf(this.cur);
    o.metrics?.epoch.labels(this.name).set(this.cur.epoch);
    o.metrics?.windowActive.labels(this.name).set(0);
    this.exportOwnership(null);
    this.connectAll();
  }

  /** Step 8: ep_ring_ownership_ratio of the current membership (the write ring); nodes that left lose their series. */
  private exportOwnership(before: VersionedRing | null): void {
    const g = this.o.metrics?.ownership;
    if (!g) return;
    const own = this.cur.writeRing.ownership();
    for (const n of before?.membership.nodes ?? []) if (!this.cur.membership.nodes.some((x) => x.id === n.id)) g.remove(this.name, n.id);
    for (const n of this.cur.membership.nodes) g.labels(this.name, n.id).set(own.get(n.id) ?? 0);
  }

  private connectAll(): void {
    if (this.o.eager === false) return;
    for (const n of this.nodes()) this.client(n);
  }

  /** Resolves when every node's client is ready (or after timeoutMs); returns the status. Startup and tests. */
  async ready(timeoutMs = 5_000): Promise<string> {
    const deadline = Date.now() + timeoutMs;
    for (const n of this.nodes()) {
      const c = this.client(n);
      while (c.status !== 'ready' && Date.now() < deadline) await new Promise((r) => setTimeout(r, 20));
    }
    return this.status();
  }

  private build(m: Membership): VersionedRing {
    validateMembership(m);
    if (m.ringId !== this.o.ringId) throw new RingConfigError(`membership of ring "${m.ringId}" offered to ring "${this.o.ringId}"`);
    for (const n of m.nodes) this.o.nodeConfig(n.id); // every node must have an address before the swap
    return new VersionedRing(m);
  }

  /** The ring routed with now (the drain mover moves keys onto its write ring). */
  get current(): VersionedRing {
    return this.cur;
  }
  get epoch(): number {
    return this.cur.epoch;
  }
  get fingerprint(): string {
    return this.cur.fingerprint;
  }
  get membership(): Membership {
    return this.cur.membership;
  }
  /** The previous epoch while the reshard window is open, else null. */
  get windowEpoch(): number | null {
    return this.activeWindow()?.ring.epoch ?? null;
  }

  /** Every node of the current membership (active and draining). */
  nodes(): string[] {
    return this.cur.membership.nodes.map((n) => n.id);
  }

  /**
   * Connect m's new nodes first (up to timeoutMs), then swap: traffic never reaches a node whose client is still
   * connecting (the hot profile would fail those requests). The follower applies memberships this way.
   */
  async applyMembershipWhenReady(m: Membership, timeoutMs = 2_000, opts: { adopt?: boolean } = {}): Promise<ApplyResult> {
    if ((m.epoch > this.cur.epoch || (opts.adopt && m.epoch !== this.cur.epoch)) && this.o.eager !== false) {
      this.build(m); // validate before connecting anything
      const deadline = Date.now() + timeoutMs;
      for (const n of m.nodes) {
        const c = this.client(n.id);
        while (c.status !== 'ready' && Date.now() < deadline) await new Promise((r) => setTimeout(r, 20));
      }
    }
    return this.applyMembership(m, opts);
  }

  /** Swap to m if it is newer. Throws (nothing changes) when m is invalid or names a node without an address. */
  applyMembership(m: Membership, opts: { adopt?: boolean } = {}): ApplyResult {
    const count = (r: string) => this.o.metrics?.membershipChanges.labels(this.name, r).inc();
    // adopt: the first membership from the authoritative source (the directory) replaces the bootstrap one from the
    // file whatever their epochs (a dev rings file may have run ahead of the directory's sequence)
    if (opts.adopt && m.epoch !== this.cur.epoch) {
      /* fall through to the swap */
    } else if (m.epoch < this.cur.epoch) return (count('stale'), 'stale');
    else if (m.epoch === this.cur.epoch) {
      const same = new VersionedRing(m).fingerprint === this.cur.fingerprint;
      count(same ? 'same' : 'conflict');
      if (!same) this.o.log?.(`[ring ${this.name}] epoch ${m.epoch} offered with another fingerprint: ignored (a membership changed without an epoch bump)`);
      return same ? 'same' : 'conflict';
    }
    let next: VersionedRing;
    try {
      next = this.build(m);
    } catch (e) {
      count('invalid');
      throw e;
    }
    const before = this.cur;
    // the swap: one assignment each; a request in flight already holds its client
    this.prev = { ring: before, until: this.clock() + this.windowMs };
    this.cur = next;
    this.draining = drainingOf(next);
    this.moved.clear();
    count('applied');
    this.o.metrics?.epoch.labels(this.name).set(next.epoch);
    this.o.metrics?.windowActive.labels(this.name).set(this.windowMs > 0 ? 1 : 0);
    this.exportOwnership(before);
    this.o.log?.(`[ring ${this.name}] epoch ${before.epoch} -> ${next.epoch} (${next.membership.nodes.map((n) => `${n.id}${n.state === 'draining' ? '(draining)' : ''}`).join(', ')}); strategy ${this.strategy}, window ${this.windowMs} ms`);
    this.connectAll(); // a node added by this change starts connecting now, before traffic reaches it
    clearTimeout(this.windowTimer);
    this.windowTimer = setTimeout(() => this.endWindow(), this.windowMs);
    this.windowTimer.unref?.();
    return 'applied';
  }

  private activeWindow(): Window | null {
    if (this.prev && this.clock() >= this.prev.until) this.endWindow();
    return this.prev;
  }

  /** Close the window: forget the previous ring, close clients of nodes that left. */
  endWindow(): void {
    clearTimeout(this.windowTimer);
    if (!this.prev) return;
    this.prev = null;
    this.moved.clear();
    this.o.metrics?.windowActive.labels(this.name).set(0);
    const keep = new Set(this.nodes());
    for (const [node, c] of this.clients) {
      if (keep.has(node)) continue;
      this.clients.delete(node);
      void closeRedis(c).catch(() => undefined);
    }
  }

  /** The client of a node (created on first use). */
  client(node: string): Redis {
    let c = this.clients.get(node);
    if (!c) {
      if (this.closed) throw new Error(`ring ${this.name} is closed`);
      const cfg = this.o.nodeConfig(node);
      c = this.o.createClient
        ? this.o.createClient(node, cfg)
        : createRedis(cfg, { profile: this.o.profile, name: `${this.o.clientName}-${node}`, metrics: this.o.redisMetrics });
      c.on('error', () => undefined);
      this.clients.set(node, c);
    }
    return c;
  }

  nodeFor(routingKey: string): string {
    return this.cur.lookupForWrite(routingKey);
  }

  clientFor(routingKey: string): Redis {
    const node = this.cur.lookupForWrite(routingKey);
    this.o.metrics?.lookups.labels(this.name, node).inc();
    return this.client(node);
  }

  /** Where routingKey's state lived before, when that is another node (ignores the strategy). */
  oldOwner(routingKey: string, now = this.cur.lookupForWrite(routingKey)): string | null {
    if (this.draining.length > 0) {
      const r = this.cur.lookup(routingKey);
      if (r !== now) return r;
    }
    const w = this.activeWindow();
    if (w && w.ring.membership.nodes.some((n) => n.state === 'active')) {
      const p = w.ring.lookupForWrite(routingKey);
      if (p !== now) return p;
    }
    return null;
  }

  previousFor(routingKey: string): RoutedClient | null {
    if (this.strategy === 'immediate' || (this.prev === null && this.draining.length === 0)) return null;
    const node = this.oldOwner(routingKey);
    return node ? { node, client: this.client(node) } : null;
  }

  ownersFor(routingKey: string): RoutedClient[] {
    const now = this.cur.lookupForWrite(routingKey);
    const out: RoutedClient[] = [{ node: now, client: this.client(now) }];
    if (this.prev !== null || this.draining.length > 0) {
      const old = this.oldOwner(routingKey, now);
      if (old) out.push({ node: old, client: this.client(old) });
    }
    return out;
  }

  prepareWrite(routingKey: string, keys: () => readonly string[]): Promise<void> | undefined {
    if (this.prev === null && this.draining.length === 0) return undefined;
    if (this.moved.has(routingKey)) return undefined;
    const now = this.cur.lookupForWrite(routingKey);
    const old = this.oldOwner(routingKey, now);
    if (!old) return undefined;
    const m = this.o.metrics;
    if (this.strategy === 'immediate') {
      this.remember(routingKey);
      m?.stateReset.labels(this.name, 'moved_no_state').inc();
      return undefined;
    }
    let p = this.inflight.get(routingKey);
    if (p) return p;
    p = (async () => {
      try {
        m?.shardOps.labels(this.name, old, 'migrate_take').inc();
        m?.shardOps.labels(this.name, now, 'migrate_restore').inc();
        const r = await moveKeys(this.client(old), this.client(now), keys());
        m?.stateMigrated.labels(this.name, r).inc();
        this.remember(routingKey);
      } catch (e) {
        // the tenant goes on with whatever the new owner has (a full bucket at worst); retried on the next touch
        m?.stateMigrated.labels(this.name, 'error').inc();
        m?.stateReset.labels(this.name, 'migrate_error').inc();
        this.o.log?.(`[ring ${this.name}] moving ${routingKey} ${old} -> ${now} failed: ${(e as Error).message}`);
      } finally {
        this.inflight.delete(routingKey);
      }
    })();
    this.inflight.set(routingKey, p);
    return p;
  }

  private remember(routingKey: string) {
    if (this.moved.size >= (this.o.memoMax ?? 200_000)) this.moved.clear();
    this.moved.add(routingKey);
  }

  /** Draining nodes of the current membership. */
  drainingNodes(): string[] {
    return [...this.draining];
  }

  /** DBSIZE of every draining node into ep_ring_drain_keys_remaining (called by the follower's poll). */
  async refreshDrainGauge(): Promise<Record<string, number>> {
    const out: Record<string, number> = {};
    for (const node of this.draining) {
      try {
        out[node] = await this.client(node).dbsize();
        this.o.metrics?.drainRemaining.labels(this.name, node).set(out[node]);
      } catch {
        /* the node is down: the gauge keeps its last value */
      }
    }
    return out;
  }

  status(): string {
    const bad: string[] = [];
    for (const n of this.cur.membership.nodes) {
      const c = this.clients.get(n.id);
      if (c && c.status !== 'ready') bad.push(`${n.id}:${c.status}`);
    }
    return bad.length === 0 ? 'ready' : `degraded(${bad.join(',')})`;
  }

  describe(): Record<string, unknown> {
    const w = this.activeWindow();
    return {
      ring: this.name,
      epoch: this.cur.epoch,
      fingerprint: this.cur.fingerprint.slice(0, 16),
      strategy: this.strategy,
      nodes: this.cur.membership.nodes,
      window: w ? { previousEpoch: w.ring.epoch, endsInMs: Math.max(0, w.until - this.clock()) } : null,
      clients: Object.fromEntries([...this.clients].map(([n, c]) => [n, c.status])),
    };
  }

  async close(): Promise<void> {
    this.closed = true;
    clearTimeout(this.windowTimer);
    await Promise.all([...this.clients.values()].map((c) => closeRedis(c).catch(() => undefined)));
    this.clients.clear();
  }

  /** The routing key of a raw Redis key (the drain mover sees only raw keys). */
  static routingKeyOf = routingKeyOf;
}

function drainingOf(r: VersionedRing): string[] {
  return r.membership.nodes.filter((n) => n.state === 'draining').map((n) => n.id);
}
