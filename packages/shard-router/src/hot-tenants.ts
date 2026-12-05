// Hot tenants (Stage 6, step 7a, S6-F7): the tenants whose events.raw key is salted.
//
//   HotTenants   the store (DirectoryStore.hot): every change is a directory change (epoch bump, directory_audit,
//                config.changed kind=hot_list), so ingest nodes converge the same way routers converge on the map.
//                The detector (source auto) never changes or removes a manual row; an operator's PUT turns any row
//                into a manual one.
//   HotList      what a producer holds: tenant -> buckets, loaded whole (a small table), refreshed by
//                config.changed kind=hot_list with an epoch above the local one (onEvent) and by a poll of the
//                directory epoch every HOT_LIST_POLL_MS (lost-event safety net). Directory down: the cached list
//                keeps being used (salting is a load-spreading choice, never a correctness one).
//   LeaderLease  a lease row in the directory (leader_lease): one holder at a time, renewed by its holder, taken over
//                after `until`. PgBouncer transaction mode allows no session advisory lock, so this replaces one.
import type { Registry } from '@prometheus-io/client';
import { Counter, Gauge } from '@prometheus-io/client';
import type { DirectoryStore } from './directory.js';
import { NOOP } from './directory.js';
import { DirectoryConflictError } from './types.js';

export const SALT_BUCKETS = [1, 2, 4, 8, 16, 32] as const;
export type HotSource = 'auto' | 'manual';

export interface HotTenant {
  tenantId: string;
  buckets: number;
  source: HotSource;
  since: Date;
  /** shard_map_epoch of the change that wrote this row. */
  epoch: number;
  reason: Record<string, unknown>;
}

export const isSaltBuckets = (n: unknown): n is number => (SALT_BUCKETS as readonly unknown[]).includes(n);

const toHot = (r: any): HotTenant => ({ tenantId: r.tenant_id, buckets: Number(r.buckets), source: r.source, since: r.since, epoch: Number(r.epoch), reason: r.reason ?? {} });
const HOT_COLS = 'tenant_id, buckets, source, since, epoch, reason';

export class HotTenants {
  constructor(private readonly store: DirectoryStore) {}

  async list(): Promise<HotTenant[]> {
    return (await this.store.q(`SELECT ${HOT_COLS} FROM hot_tenants ORDER BY tenant_id`)).map(toHot);
  }

  /** The list and the directory epoch it belongs to, in one statement (a producer's load). */
  async snapshot(): Promise<{ epoch: number; tenants: HotTenant[] }> {
    const r = await this.store.q(
      `SELECT (SELECT epoch FROM shard_map_epoch WHERE id = 1) AS map_epoch,
              coalesce((SELECT json_agg(json_build_object('tenant_id', tenant_id, 'buckets', buckets, 'source', source, 'since', since, 'epoch', epoch, 'reason', reason)) FROM hot_tenants), '[]'::json) AS tenants`,
    );
    return { epoch: Number(r[0]?.map_epoch ?? 0), tenants: (r[0]?.tenants ?? []).map((x: any) => toHot({ ...x, since: new Date(x.since) })) };
  }

  async get(tenantId: string): Promise<HotTenant | null> {
    const r = await this.store.q(`SELECT ${HOT_COLS} FROM hot_tenants WHERE tenant_id = $1`, [tenantId]);
    return r[0] ? toHot(r[0]) : null;
  }

  /**
   * Salt a tenant with `buckets`. source manual (operator): always written, an auto row becomes manual. source auto
   * (detector): written only if the tenant has no manual row; an auto row with the same buckets is a no-op (no epoch
   * bump). Returns the row, or null when nothing changed.
   */
  async set(tenantId: string, buckets: number, source: HotSource, operator: string, reason: Record<string, unknown> = {}): Promise<{ hot: HotTenant | null; epoch: number | null }> {
    if (!isSaltBuckets(buckets)) throw new DirectoryConflictError(`buckets must be one of ${SALT_BUCKETS.join(', ')}`);
    const r = await this.store.change(
      operator,
      'set_hot_tenant',
      { tenant_id: tenantId, buckets, source, ...(Object.keys(reason).length ? { reason } : {}) },
      async (tx, epoch) => {
        const cur = await tx.query('SELECT buckets, source FROM hot_tenants WHERE tenant_id = $1 FOR UPDATE', [tenantId]);
        const row = cur.rows[0];
        if (source === 'auto' && row?.source === 'manual') return NOOP;
        if (row && Number(row.buckets) === buckets && row.source === source) return NOOP;
        const w = await tx.query(
          `INSERT INTO hot_tenants (tenant_id, buckets, source, epoch, reason) VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (tenant_id) DO UPDATE SET buckets = excluded.buckets, source = excluded.source, epoch = excluded.epoch, reason = excluded.reason,
             since = CASE WHEN hot_tenants.buckets = excluded.buckets THEN hot_tenants.since ELSE now() END
           RETURNING ${HOT_COLS}`,
          [tenantId, buckets, source, epoch, JSON.stringify(reason)],
        );
        return toHot(w.rows[0]);
      },
      { kind: 'hot_list' },
    );
    return { hot: r.result, epoch: r.epoch };
  }

  /**
   * Unsalt a tenant. `onlySource: 'auto'` (the detector) removes only an auto row: a manual row stays. Returns false
   * when nothing was removed (no epoch bump).
   */
  async unset(tenantId: string, operator: string, o: { onlySource?: HotSource; reason?: Record<string, unknown> } = {}): Promise<{ removed: boolean; epoch: number | null }> {
    const r = await this.store.change(
      operator,
      'unset_hot_tenant',
      { tenant_id: tenantId, ...(o.onlySource ? { only_source: o.onlySource } : {}), ...(o.reason ? { reason: o.reason } : {}) },
      async (tx) => {
        const d = o.onlySource
          ? await tx.query('DELETE FROM hot_tenants WHERE tenant_id = $1 AND source = $2', [tenantId, o.onlySource])
          : await tx.query('DELETE FROM hot_tenants WHERE tenant_id = $1', [tenantId]);
        return (d.rowCount ?? 0) === 0 ? NOOP : true;
      },
      { kind: 'hot_list' },
    );
    return { removed: r.result === true, epoch: r.epoch };
  }
}

// ------------------------------------------------------------------------------------------------------ HotList
export interface HotListOptions {
  directory: DirectoryStore;
  service: string;
  /** HOT_LIST_POLL_MS (default 5000; 0 = no poll, events and refresh() only). */
  pollMs?: number;
  registry?: Registry;
  log?: (line: string) => void;
  clock?: () => number;
}

export class HotListMetrics {
  readonly epoch: Gauge<string>;
  readonly tenants: Gauge<string>;
  readonly refresh: Counter<string>;
  /** step 8: one series per hot tenant (the list is small and bounded by the operator / detector) */
  readonly tenant: Gauge<string>;
  constructor(registry: Registry) {
    const registers = [registry];
    this.epoch = new Gauge({ name: 'ep_hot_list_epoch', help: 'Directory epoch of the hot-tenant list this process salts with (step 7a).', labelNames: ['service'], registers });
    this.tenants = new Gauge({ name: 'ep_hot_list_tenants', help: 'Tenants in the hot-tenant list this process salts with.', labelNames: ['service'], registers });
    this.tenant = new Gauge({ name: 'ep_hot_tenant_buckets', help: 'K (salt buckets) of each tenant in the hot list this process salts with, by source (auto | manual) (step 8: HotTenantDetected).', labelNames: ['service', 'tenant', 'source'], registers });
    this.refresh = new Counter({ name: 'ep_hot_list_refresh_total', help: 'Hot-list refreshes by trigger (start | event | poll | manual) and result (ok | error | stale).', labelNames: ['service', 'trigger', 'result'], registers });
  }
}
const metricsByRegistry = new WeakMap<Registry, HotListMetrics>();
const hotListMetricsFor = (r: Registry) => {
  let m = metricsByRegistry.get(r);
  if (!m) metricsByRegistry.set(r, (m = new HotListMetrics(r)));
  return m;
};

export class HotList {
  private buckets = new Map<string, number>();
  /** tenant -> source of the series exported in ep_hot_tenant_buckets (to remove the ones that left) */
  private exported = new Map<string, string>();
  private epochValue = -1;
  private loadedAt = 0;
  private timer?: NodeJS.Timeout;
  private refreshing: Promise<void> | null = null;
  private lastError?: string;
  private readonly hot: HotTenants;
  private readonly m?: HotListMetrics;
  private readonly clock: () => number;

  constructor(readonly o: HotListOptions) {
    this.hot = new HotTenants(o.directory);
    this.m = o.registry ? hotListMetricsFor(o.registry) : undefined;
    this.clock = o.clock ?? Date.now;
  }

  /** Load once (an error is kept and retried by the poll: a producer starts unsalted while the directory is down). */
  async start(): Promise<this> {
    await this.refresh('start').catch(() => undefined);
    if (!this.timer && (this.o.pollMs ?? 5_000) > 0) {
      this.timer = setInterval(() => void this.poll().catch(() => undefined), this.o.pollMs ?? 5_000);
      this.timer.unref?.();
    }
    return this;
  }

  stop(): void {
    clearInterval(this.timer);
    this.timer = undefined;
  }

  /** Buckets for a tenant: 0 = not salted. Synchronous, on the request path. */
  bucketsFor(tenantId: string): number {
    return this.buckets.get(tenantId) ?? 0;
  }

  epoch(): number {
    return this.epochValue;
  }

  entries(): Record<string, number> {
    return Object.fromEntries(this.buckets);
  }

  describe() {
    return { epoch: this.epochValue, tenants: this.entries(), loaded_at: this.loadedAt ? new Date(this.loadedAt).toISOString() : null, last_error: this.lastError ?? null, poll_ms: this.o.pollMs ?? 5_000 };
  }

  /** config.changed kind=hot_list: reload when the event is newer than what we hold (stale events are ignored). */
  async onEvent(epoch: number | null): Promise<boolean> {
    if (epoch !== null && epoch <= this.epochValue) {
      this.m?.refresh.labels(this.o.service, 'event', 'stale').inc();
      return false;
    }
    await this.refresh('event');
    return true;
  }

  /** Poll: read the directory epoch (one row); reload when it moved. */
  async poll(): Promise<void> {
    try {
      const e = await this.o.directory.epoch();
      if (e === this.epochValue) return;
    } catch (err) {
      this.lastError = (err as Error).message;
      this.m?.refresh.labels(this.o.service, 'poll', 'error').inc();
      return;
    }
    await this.refresh('poll');
  }

  /** Reload the whole list now (concurrent calls share one load). */
  refresh(trigger: 'start' | 'event' | 'poll' | 'manual' = 'manual'): Promise<void> {
    if (this.refreshing) return this.refreshing;
    this.refreshing = (async () => {
      try {
        const s = await this.hot.snapshot();
        if (s.epoch < this.epochValue) {
          this.m?.refresh.labels(this.o.service, trigger, 'stale').inc();
          return;
        }
        const before = this.buckets;
        this.buckets = new Map(s.tenants.map((t) => [t.tenantId, t.buckets]));
        this.epochValue = s.epoch;
        this.loadedAt = this.clock();
        this.lastError = undefined;
        this.m?.epoch.labels(this.o.service).set(s.epoch);
        this.m?.tenants.labels(this.o.service).set(this.buckets.size);
        if (this.m) {
          const next = new Map(s.tenants.map((t) => [t.tenantId, t.source]));
          for (const [t, src] of this.exported) if (next.get(t) !== src) this.m.tenant.remove(this.o.service, t, src);
          for (const t of s.tenants) this.m.tenant.labels(this.o.service, t.tenantId, t.source).set(t.buckets);
          this.exported = next;
        }
        this.m?.refresh.labels(this.o.service, trigger, 'ok').inc();
        if (!sameMap(before, this.buckets)) this.o.log?.(`[hot-list] epoch ${s.epoch}: ${this.buckets.size} salted tenant(s) ${JSON.stringify(this.entries())}`);
      } catch (e) {
        this.lastError = (e as Error).message;
        this.m?.refresh.labels(this.o.service, trigger, 'error').inc();
        throw e;
      } finally {
        this.refreshing = null;
      }
    })();
    return this.refreshing;
  }
}

function sameMap(a: Map<string, number>, b: Map<string, number>): boolean {
  if (a.size !== b.size) return false;
  for (const [k, v] of a) if (b.get(k) !== v) return false;
  return true;
}

// -------------------------------------------------------------------------------------------------- LeaderLease
export interface LeaseState {
  held: boolean;
  token: number;
  owner: string;
}

/** One holder of `name` at a time; acquire() also renews. A holder that stops renewing loses it after ttlMs. */
export class LeaderLease {
  private token = 0;
  constructor(
    private readonly store: DirectoryStore,
    readonly name: string,
    readonly owner: string,
    readonly ttlMs: number,
  ) {}

  /** Take the lease if it is free, expired or ours (renewing it). */
  async acquire(): Promise<LeaseState> {
    const r = await this.store.q<{ owner: string; token: string }>(
      `INSERT INTO leader_lease (name, owner, until, token) VALUES ($1, $2, now() + make_interval(secs => $3::float8 / 1000), 1)
       ON CONFLICT (name) DO UPDATE SET owner = excluded.owner, until = excluded.until,
         token = CASE WHEN leader_lease.owner = excluded.owner THEN leader_lease.token ELSE leader_lease.token + 1 END
         WHERE leader_lease.owner = excluded.owner OR leader_lease.until < now()
       RETURNING owner, token`,
      [this.name, this.owner, this.ttlMs],
    );
    if (r[0]) {
      this.token = Number(r[0].token);
      return { held: true, token: this.token, owner: this.owner };
    }
    this.token = 0;
    const cur = await this.store.q<{ owner: string; token: string }>('SELECT owner, token FROM leader_lease WHERE name = $1', [this.name]);
    return { held: false, token: Number(cur[0]?.token ?? 0), owner: cur[0]?.owner ?? '' };
  }

  /** Give it up at once (shutdown), so another instance does not wait for the expiry. */
  async release(): Promise<void> {
    await this.store.q('UPDATE leader_lease SET until = now() WHERE name = $1 AND owner = $2', [this.name, this.owner]);
    this.token = 0;
  }

  get held(): boolean {
    return this.token > 0;
  }
}
