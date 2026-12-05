// ShardRouter (Stage 6, step 5b, S6-F5): tenant -> Postgres shard.
//
// The map (shards, placements, overrides, epoch) is loaded whole at start, in one snapshot (small tables), and kept
// in memory. It is refreshed:
//   event   config.changed kind=shard_map with an epoch above the local one (onEvent; ConfigInvalidator's hook)
//   poll    every SHARD_MAP_POLL_MS the epoch is read (one row); a newer one reloads the map (lost-event safety net)
//   miss    a tenant without a cached placement: one single-row read, cached
// A stale event (epoch <= local) is ignored.
//
// Two questions, two answers:
//   shardFor(t)        where t's data IS: its placement. Routing reads and writes anywhere else would be wrong, so an
//                      override never redirects traffic: pinning a tenant elsewhere is a planned move (step 6).
//   targetShardFor(t)  where t SHOULD be: override > placement > ring (the ring over ACTIVE shards, by weight).
//                      placeNewTenant() places a new tenant there.
//
// Directory down: routing continues from the cached map (the data plane keeps working); a cache miss and placing a
// new tenant fail with DirectoryUnavailableError (tenant creation -> 503 directory_unavailable);
// ep_shard_map_age_seconds grows. This is the S12 behaviour.
import type { Pool, PoolClient } from 'pg';
import type { Registry } from '@prometheus-io/client';
import { HashRing } from '@eventpulse/hashring';
import { beginTx, createPool, createReplicaReads, withCredentials } from '@eventpulse/pg';
import type { ReadOpts, ReadRoutingConfig, ReplicaReads, RoutedResult, TxOptions } from '@eventpulse/pg';
import type { DirectoryStore } from './directory.js';
import { shardRouterMetricsFor } from './metrics.js';
import type { ShardRouterMetrics } from './metrics.js';
import { DirectoryUnavailableError, NotPlacedError, UnknownShardError } from './types.js';
import type { Override, Placement, RawMap, ShardInfo } from './types.js';

export type PoolKindForShard = 'txn' | 'session' | 'read';

export interface ShardRouterOptions {
  directory: DirectoryStore;
  service: string;
  /** user / password for the shard DSNs (the directory stores none): a URL of this service, e.g. DATABASE_URL. */
  credentialsFrom?: string;
  /** SHARD_MAP_POLL_MS (default 5000). */
  pollMs?: number;
  registry?: Registry;
  /** Clients per shard pool (default 4). */
  poolMax?: number;
  queryTimeoutMs?: number;
  /** Replica reads on shards that have a dsn_replica (step 2b routing); absent = reads on the shard's primary. */
  readRouting?: Omit<ReadRoutingConfig, 'replicaUrl'>;
  /** FREEZE_RETRY_MS: how long a write of a frozen tenant (EP002) is retried before it fails (default 5000). */
  freezeRetryMs?: number;
  /** Check tenant_fence on every read (a stale router must not read a moved tenant's leftover rows; default true). */
  fenceCheckReads?: boolean;
  log?: (line: string) => void;
  clock?: () => number;
}

export type ScatterMode = 'all-or-error' | 'partial';

export interface ScatterShard {
  id: string;
  ok: boolean;
  ms: number;
  error?: string;
}

export interface ScatterResult<R> {
  /** Every answering shard's rows, each with its shard_id. */
  rows: (R & { shard_id: string })[];
  shards: ScatterShard[];
  /** At least one shard did not answer (mode partial only: all-or-error throws instead). */
  partial: boolean;
}

class ScatterTimeout extends Error {
  constructor(shard: string, ms: number) {
    super(`shard ${shard} did not answer within ${ms} ms`);
  }
}

/** all-or-error and a shard did not answer: the caller answers 503 with the failed shard ids. */
export class ScatterError extends Error {
  readonly code = 'scatter_incomplete';
  constructor(readonly failed: string[], readonly shards: ScatterShard[]) {
    super(`shards ${failed.join(', ')} did not answer`);
    this.name = 'ScatterError';
  }
}

/** The error a shard raises when a tenant was fenced by a migration (step 6): refresh the map and retry once. */
export const FENCED_SQLSTATE = 'EP001';
/** Step 6b: the tenant is frozen for a cutover (retryable: wait and retry, then it is on the new shard). */
export const FROZEN_SQLSTATE = 'EP002';

export const fenceCode = (e: unknown): 'moved' | 'frozen' | null => {
  const c = (e as { code?: string })?.code;
  return c === FENCED_SQLSTATE ? 'moved' : c === FROZEN_SQLSTATE ? 'frozen' : null;
};

interface MapState {
  epoch: number;
  shards: Map<string, ShardInfo>;
  placements: Map<string, Placement>;
  overrides: Map<string, Override>;
  ring: HashRing | null;
}

function buildState(m: RawMap): MapState {
  const active = m.shards.filter((s) => s.state === 'active');
  let ring: HashRing | null = null;
  if (active.length > 0) {
    ring = new HashRing();
    for (const s of active) ring.add({ id: s.shardId, weight: s.weight });
  }
  return {
    epoch: m.epoch,
    shards: new Map(m.shards.map((s) => [s.shardId, s])),
    placements: new Map(m.placements.map((p) => [p.tenantId, p])),
    overrides: new Map(m.overrides.map((o) => [o.tenantId, o])),
    ring,
  };
}

export class ShardRouter {
  private state: MapState | null = null;
  private confirmedAt = 0;
  private timer?: NodeJS.Timeout;
  private refreshing: Promise<void> | null = null;
  private readonly pools = new Map<string, Pool>();
  private readonly reads = new Map<string, ReplicaReads>();
  private readonly m?: ShardRouterMetrics;
  private readonly clock: () => number;
  private lastError?: string;

  constructor(readonly o: ShardRouterOptions) {
    this.clock = o.clock ?? Date.now;
    this.m = o.registry ? shardRouterMetricsFor(o.registry) : undefined;
    this.m?.ages.set(o.service, () => (this.confirmedAt ? (this.clock() - this.confirmedAt) / 1000 : -1));
    this.m?.placements.set(o.service, () => this.tenantsPerShard());
  }

  /** Step 8: tenants placed on each shard that is not retired (0 for an empty one), from the map routed with. */
  tenantsPerShard(): { shard: string; state: string; tenants: number }[] {
    if (!this.state) return [];
    const n = new Map<string, number>();
    for (const p of this.state.placements.values()) n.set(p.shardId, (n.get(p.shardId) ?? 0) + 1);
    return [...this.state.shards.values()].filter((s) => s.state !== 'retired').map((s) => ({ shard: s.shardId, state: s.state, tenants: n.get(s.shardId) ?? 0 }));
  }

  // ------------------------------------------------------------------------------------------------- lifecycle
  /** Load the map (errors are kept and retried by the poll: a router can start while the directory is down). */
  async start(): Promise<this> {
    await this.refresh('start').catch(() => undefined);
    if (!this.timer && (this.o.pollMs ?? 5_000) > 0) {
      this.timer = setInterval(() => void this.poll(), this.o.pollMs ?? 5_000);
      this.timer.unref?.();
    }
    return this;
  }

  async stop(): Promise<void> {
    clearInterval(this.timer);
    this.timer = undefined;
    await Promise.all([...this.reads.values()].map((r) => r.stop()));
    await Promise.all([...this.pools.values()].map((p) => p.end().catch(() => undefined)));
    this.pools.clear();
    this.reads.clear();
  }

  /** The map epoch routed with (0 before the first load). */
  epoch(): number {
    return this.state?.epoch ?? 0;
  }

  get loaded(): boolean {
    return this.state !== null;
  }

  /** Seconds since the directory last confirmed the map (-1 never). */
  ageSeconds(): number {
    return this.confirmedAt ? (this.clock() - this.confirmedAt) / 1000 : -1;
  }

  /** Reload the whole map; concurrent callers share one load. A map older than the one held is not taken. */
  refresh(trigger: 'start' | 'event' | 'poll' | 'manual' | 'fenced'): Promise<void> {
    if (this.refreshing) return this.refreshing;
    this.refreshing = (async () => {
      try {
        const raw = await this.o.directory.loadMap();
        this.confirmedAt = this.clock();
        if (this.state && raw.epoch < this.state.epoch) {
          this.m?.refresh.labels(this.o.service, trigger, 'stale').inc();
          return;
        }
        const before = this.state?.epoch;
        this.state = buildState(raw);
        this.lastError = undefined;
        this.m?.epoch.labels(this.o.service).set(raw.epoch);
        // step 8: every routable shard has a route series from the start, so a shard nobody routes to counts as 0 in a
        // skew ratio (max / avg) instead of being left out of the average
        for (const s of this.state.shards.values()) if (s.state === 'active' || s.state === 'draining') this.m?.routes.labels(s.shardId, 'txn').inc(0);
        this.m?.refresh.labels(this.o.service, trigger, 'ok').inc();
        this.warmReads();
        if (before !== raw.epoch) this.o.log?.(`[shard-router] map epoch ${before ?? '-'} -> ${raw.epoch} (${trigger}): ${raw.shards.length} shards, ${raw.placements.length} placements`);
      } catch (e) {
        this.m?.refresh.labels(this.o.service, trigger, 'error').inc();
        const msg = (e as Error).message;
        if (msg !== this.lastError) this.o.log?.(`[shard-router] map refresh failed (${trigger}): ${msg}; routing with epoch ${this.epoch()}`);
        this.lastError = msg;
        throw e;
      } finally {
        this.refreshing = null;
      }
    })();
    return this.refreshing;
  }

  /** config.changed kind=shard_map: reload when the event's epoch is above ours; a stale event is ignored. */
  async onEvent(epoch: number | null): Promise<boolean> {
    if (epoch !== null && epoch <= this.epoch()) return false;
    await this.refresh('event');
    return true;
  }

  /** The safety net: read the epoch (one row), reload when it moved. */
  async poll(): Promise<void> {
    try {
      const e = await this.o.directory.epoch();
      this.confirmedAt = this.clock();
      if (!this.state || e > this.state.epoch) await this.refresh('poll');
    } catch {
      this.m?.refresh.labels(this.o.service, 'poll', 'error').inc();
    }
  }

  // --------------------------------------------------------------------------------------------------- routing
  private requireState(): MapState {
    if (!this.state) throw new DirectoryUnavailableError('shard map not loaded yet (directory unreachable since start)');
    return this.state;
  }

  shard(shardId: string): ShardInfo {
    const s = this.requireState().shards.get(shardId);
    if (!s) {
      this.m?.errors.labels('unknown_shard').inc();
      throw new UnknownShardError(shardId);
    }
    return s;
  }

  shards(): ShardInfo[] {
    return [...this.requireState().shards.values()];
  }

  /** Where the tenant's data is (its placement), from the cached map. Throws NotPlacedError when not cached. */
  shardFor(tenantId: string): ShardInfo {
    const st = this.requireState();
    const p = st.placements.get(tenantId);
    if (!p) {
      this.m?.errors.labels('not_placed').inc();
      throw new NotPlacedError(tenantId);
    }
    return this.shard(p.shardId);
  }

  placementOf(tenantId: string): Placement | null {
    return this.state?.placements.get(tenantId) ?? null;
  }

  /** shardFor, with one directory read on a cache miss (a tenant placed after our last refresh). */
  async resolve(tenantId: string): Promise<ShardInfo> {
    const st = this.requireState();
    if (st.placements.has(tenantId)) return this.shardFor(tenantId);
    let t;
    try {
      t = await this.o.directory.tenant(tenantId);
      this.m?.refresh.labels(this.o.service, 'miss', 'ok').inc();
    } catch (e) {
      this.m?.refresh.labels(this.o.service, 'miss', 'error').inc();
      if (e instanceof DirectoryUnavailableError) this.m?.errors.labels('directory_unavailable').inc();
      throw e;
    }
    if (t.override) st.overrides.set(tenantId, t.override);
    if (!t.placement) {
      this.m?.errors.labels('not_placed').inc();
      throw new NotPlacedError(tenantId);
    }
    st.placements.set(tenantId, t.placement);
    if (!st.shards.has(t.placement.shardId)) await this.refresh('manual'); // a shard registered after our load
    return this.shardFor(tenantId);
  }

  /** Where the tenant SHOULD be: override > placement > ring over active shards (by weight). */
  targetShardFor(tenantId: string): ShardInfo {
    const st = this.requireState();
    const o = st.overrides.get(tenantId);
    if (o) return this.shard(o.shardId);
    const p = st.placements.get(tenantId);
    if (p) return this.shard(p.shardId);
    if (!st.ring) throw new UnknownShardError('(no active shard)');
    return this.shard(st.ring.lookup(tenantId));
  }

  /**
   * Place a new tenant (idempotent): an existing placement is returned as is; otherwise the directory records
   * override > ring, and a tenant placed concurrently by another node comes back as that node placed it.
   * Directory down -> DirectoryUnavailableError (tenant creation answers 503 directory_unavailable).
   */
  async placeNewTenant(tenantId: string, operator = this.o.service): Promise<{ shard: ShardInfo; created: boolean }> {
    if (this.state?.placements.has(tenantId)) return { shard: this.shardFor(tenantId), created: false };
    let t;
    try {
      t = await this.o.directory.tenant(tenantId); // the freshest override / placement, not the cached one
    } catch (e) {
      if (e instanceof DirectoryUnavailableError) this.m?.errors.labels('directory_unavailable').inc();
      throw e;
    }
    const st = this.requireState();
    if (t.placement) {
      st.placements.set(tenantId, t.placement);
      return { shard: this.shard(t.placement.shardId), created: false };
    }
    if (t.override) st.overrides.set(tenantId, t.override);
    const target = t.override ? this.shard(t.override.shardId) : this.targetShardFor(tenantId);
    let r;
    try {
      r = await this.o.directory.placeTenant(tenantId, target.shardId, operator);
    } catch (e) {
      if (e instanceof DirectoryUnavailableError) this.m?.errors.labels('directory_unavailable').inc();
      throw e;
    }
    st.placements.set(tenantId, r.placement);
    return { shard: this.shard(r.placement.shardId), created: r.created };
  }

  // ----------------------------------------------------------------------------------------------------- pools
  /** The pool of a shard (created on first use): txn (PgBouncer transaction pool), session, read (replica if any). */
  pool(shardId: string, kind: PoolKindForShard = 'txn'): Pool {
    const s = this.shard(shardId);
    const dsn = kind === 'session' ? s.dsnSession : kind === 'read' ? (s.dsnReplica ?? s.dsnTxn) : s.dsnTxn;
    const key = `${shardId}:${kind === 'read' && !s.dsnReplica ? 'txn' : kind}:${dsn}`;
    let p = this.pools.get(key);
    if (!p) {
      p = createPool({
        url: withCredentials(dsn, this.o.credentialsFrom),
        name: `${this.o.service}:${shardId}${kind === 'txn' ? '' : `:${kind}`}`,
        kind: kind === 'session' ? 'session' : 'txn',
        max: this.o.poolMax ?? 4,
        queryTimeoutMs: this.o.queryTimeoutMs,
        onIdleError: () => undefined,
      });
      this.pools.set(key, p);
    }
    this.m?.routes.labels(shardId, kind).inc();
    return p;
  }

  /**
   * Step 6b fences: `fn` runs on the tenant's shard pool; a write the shard rejects as
   *   EP002 frozen  (a cutover's freeze) is retried with a growing pause until FREEZE_RETRY_MS, then thrown (every
   *                 fourth retry re-reads the placement: the directory may have flipped already);
   *   EP001 moved   (a stale map) refreshes the tenant's placement (one directory read) and retries once on the new
   *                 shard: the router fails loudly on the old shard and corrects itself.
   * fn must be a whole unit (its own transaction): it runs again on a retry.
   */
  async retryFenced<T>(tenantId: string, fn: (pool: Pool, shard: ShardInfo) => Promise<T>): Promise<T> {
    const deadline = this.clock() + (this.o.freezeRetryMs ?? 5_000);
    let moved = 0;
    for (let attempt = 0; ; attempt++) {
      const shard = await this.resolve(tenantId);
      try {
        return await fn(this.pool(shard.shardId, 'txn'), shard);
      } catch (e) {
        const f = fenceCode(e);
        if (!f) throw e;
        this.m?.fenced.labels(shard.shardId, f).inc();
        if (f === 'moved') {
          if (moved++ > 0) throw e;
          await this.forget(tenantId);
          continue;
        }
        if (this.clock() >= deadline) throw e;
        await new Promise((r) => setTimeout(r, Math.min(50 * 2 ** Math.min(attempt, 4), 500)));
        // the freeze may be over by a flip whose moved fence is not written yet (a migrator crashed between the two):
        // now and then re-read the placement, so the write follows the directory instead of waiting on the old shard
        if (attempt % 4 === 3) await this.forget(tenantId);
      }
    }
  }

  /** Drop the cached placement of a tenant and reload the map (a fence said it moved). */
  async forget(tenantId: string): Promise<void> {
    this.state?.placements.delete(tenantId);
    await this.refresh('fenced').catch(() => undefined);
  }

  /** A transaction on the tenant's shard; fenced writes are retried (retryFenced). */
  async withTenantTx<T>(tenantId: string, fn: (c: PoolClient, shard: ShardInfo) => Promise<T>, opts: TxOptions = {}): Promise<T> {
    return this.retryFenced(tenantId, async (pool, shard) => {
      const end = this.m?.txDuration.labels(shard.shardId).startTimer();
      const c = await pool.connect().catch((e) => {
        end?.();
        throw e;
      });
      let broken = false;
      try {
        await beginTx(c, opts);
        const out = await fn(c, shard);
        await c.query('COMMIT');
        return out;
      } catch (e) {
        try {
          await c.query('ROLLBACK');
        } catch {
          broken = true;
        }
        throw e;
      } finally {
        c.release(broken);
        end?.();
      }
    });
  }

  /** The step 2b reads of a shard (its replica when it has one and readRouting is configured), created once. */
  private readsOf(shard: ShardInfo): ReplicaReads {
    let r = this.reads.get(shard.shardId);
    if (!r) {
      r = createReplicaReads({
        service: `${this.o.service}:${shard.shardId}`,
        primary: this.pool(shard.shardId, 'txn'),
        config: { maxLagMs: this.o.readRouting?.maxLagMs ?? 3_000, probeMs: this.o.readRouting?.probeMs ?? 1_000, replicaUrl: shard.dsnReplica && this.o.readRouting ? withCredentials(shard.dsnReplica, this.o.credentialsFrom) : undefined },
        registry: this.o.registry, // ep_pg_read_route_total / lag metrics per shard ("<service>:<shard>")
        poolMax: this.o.poolMax ?? 4,
        queryTimeoutMs: this.o.queryTimeoutMs,
      });
      r.start();
      this.reads.set(shard.shardId, r);
    }
    return r;
  }

  /** Shards with a replica get their lag probe at once (a cold probe would send the first reads to the primary). */
  private warmReads(): void {
    if (!this.o.readRouting || !this.state) return;
    for (const s of this.state.shards.values()) if (s.dsnReplica && (s.state === 'active' || s.state === 'draining')) this.readsOf(s);
  }

  /** A read on the tenant's shard with step 2b's routing (replica when the shard has one and it is fresh). */
  async read<R = Record<string, any>>(tenantId: string, sql: string, params: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>> {
    for (let attempt = 0; ; attempt++) {
      const shard = await this.resolve(tenantId);
      this.m?.routes.labels(shard.shardId, 'read').inc();
      const [r, moved] = await Promise.all([this.readsOf(shard).router.read<R>(sql, params, opts), this.movedAway(shard.shardId, tenantId)]);
      // step 6b: a moved tenant's leftover rows (before the cleanup) must not be read by a stale router
      if (!moved || attempt > 0) return r;
      this.m?.fenced.labels(shard.shardId, 'moved_read').inc();
      await this.forget(tenantId);
    }
  }

  /** The shard has fenced the tenant as moved (one primary-key lookup on tenant_fence; off with fenceCheckReads). */
  private async movedAway(shardId: string, tenantId: string): Promise<boolean> {
    if (this.o.fenceCheckReads === false) return false;
    try {
      const r = await this.pool(shardId, 'txn').query("SELECT 1 FROM tenant_fence WHERE tenant_id = $1 AND state = 'moved'", [tenantId]);
      return (r.rowCount ?? 0) > 0;
    } catch {
      return false; // a shard without the fence table (not migrated yet) or a hiccup: the read stands
    }
  }

  /**
   * Scatter-gather (step 5c): the query on every shard that holds data (active and draining), in parallel, each with
   * its own timeout. mode 'partial': the rows of the shards that answered, partial = true when one did not;
   * 'all-or-error': any missing shard -> ScatterError (the caller answers 503). Cross-tenant admin reads only.
   */
  async scatter<R = Record<string, any>>(sql: string, params: unknown[], o: { perShardTimeoutMs?: number; mode?: ScatterMode } = {}): Promise<ScatterResult<R>> {
    const mode = o.mode ?? 'partial';
    const timeoutMs = o.perShardTimeoutMs ?? 2_000;
    const targets = this.shards().filter((s) => s.state === 'active' || s.state === 'draining');
    const t0 = performance.now();
    const parts = await Promise.all(
      targets.map(async (s) => {
        const t = performance.now();
        let timer: NodeJS.Timeout | undefined;
        try {
          const q = this.pool(s.shardId, 'txn').query(sql, params);
          q.catch(() => undefined); // a late failure after the timeout must not be unhandled
          const r = await Promise.race([q, new Promise<never>((_, rej) => (timer = setTimeout(() => rej(new ScatterTimeout(s.shardId, timeoutMs)), timeoutMs)))]);
          const ms = performance.now() - t;
          this.m?.scatterShard.labels(s.shardId, 'ok').observe(ms / 1000);
          return { id: s.shardId, ok: true, ms: Math.round(ms), rows: (r.rows as R[]).map((row) => ({ ...row, shard_id: s.shardId })) };
        } catch (e) {
          const ms = performance.now() - t;
          const result = e instanceof ScatterTimeout ? 'timeout' : 'error';
          this.m?.scatterShard.labels(s.shardId, result).observe(ms / 1000);
          return { id: s.shardId, ok: false, ms: Math.round(ms), error: `${result}: ${(e as Error).message}`, rows: [] as (R & { shard_id: string })[] };
        } finally {
          clearTimeout(timer);
        }
      }),
    );
    this.m?.scatterGather.labels(mode).observe((performance.now() - t0) / 1000);
    const partial = parts.some((p) => !p.ok);
    if (partial) this.m?.scatterPartial.labels(mode).inc();
    const shards = parts.map(({ rows: _rows, ...p }) => p);
    if (partial && mode === 'all-or-error') throw new ScatterError(shards.filter((p) => !p.ok).map((p) => p.id), shards);
    return { rows: parts.flatMap((p) => p.rows), shards, partial };
  }

  describe(): Record<string, unknown> {
    const st = this.state;
    return {
      epoch: this.epoch(),
      age_s: this.ageSeconds(),
      last_error: this.lastError ?? null,
      shards: st ? [...st.shards.values()].map((s) => ({ shard_id: s.shardId, state: s.state, weight: s.weight, replica: !!s.dsnReplica })) : [],
      placements: st?.placements.size ?? 0,
      overrides: st?.overrides.size ?? 0,
      pools: [...this.pools.keys()].map((k) => k.split(':').slice(0, 2).join(':')),
    };
  }
}
