// Hot-tenant detection (Stage 6, step 7a, S6-F7): salt a tenant automatically when one Kafka partition cannot carry it.
//
// Every HOT_DETECT_INTERVAL_MS the leader (the tenant-migrator holding the 'hot-detector' lease in the directory)
// reads every tenant's ingest rate (events/s) from a RateSource and feeds HotDecider:
//
//   threshold   min of the enabled limits: HOT_TENANT_SHARE x HOT_PARTITION_CAPACITY_EPS (a share of one
//               partition's measured capacity) and HOT_TENANT_EVENTS_PER_S (an absolute rate); 0 disables a limit
//   salt        rate > threshold for HOT_DETECT_FOR consecutive intervals -> hot_tenants (source auto,
//               K = HOT_DEFAULT_BUCKETS)
//   unsalt      an AUTO row whose rate stayed below threshold / 2 for HOT_UNSALT_FOR consecutive intervals
//               (hysteresis: a tenant oscillating around the threshold is not flipped back and forth; every flip
//               of K is a new epoch, and a duplicate straddling it may land on another partition)
//   manual      a manual row is never changed or removed by the detector
//
// Streaks live in the leader's memory: a new leader starts from zero (it waits HOT_DETECT_FOR intervals before its
// first decision, the safe direction). A rate source that fails skips the interval (no decision on missing data).
//
// Rate sources (HOT_RATE_SOURCE):
//   prometheus  (default) HOT_PROM_QUERY at PROMETHEUS_URL, a vector with a `tenant` label; default
//               sum by (tenant) (rate(ep_ratelimit_requests_total{decision="allowed"}[30s])): the Stage 5 per-tenant
//               counter of every ingest node. Tenants folded into "__other__" (past TENANT_LABEL_MAX) are skipped.
//   redis       the Stage 5 durable usage counters usage:{tenant}:<yyyymmdd> (field allowed) in REDIS_URL: the
//               difference between two reads over the elapsed time. No Prometheus needed.
import type { Registry } from '@prometheus-io/client';
import { Counter, Gauge } from '@prometheus-io/client';
import { HotTenants, LeaderLease } from '@eventpulse/shard-router';
import type { DirectoryStore, HotTenant } from '@eventpulse/shard-router';

export interface HotDetectConfig {
  enabled: boolean;
  intervalMs: number;
  /** Share of one partition's capacity (0..1); 0 = this limit is off. */
  share: number;
  /** One partition's measured capacity, events/s. */
  partitionCapacityEps: number;
  /** Absolute rate limit, events/s; 0 = off. */
  eventsPerS: number;
  detectFor: number;
  unsaltFor: number;
  defaultBuckets: number;
  rateSource: 'prometheus' | 'redis';
  prometheusUrl: string;
  promQuery: string;
  leaseMs: number;
}

export type Decision = { tenantId: string; action: 'salt' | 'unsalt'; rate: number; threshold: number; intervals: number };

export interface TenantView {
  /** Current hot-list row, if any. */
  hot?: Pick<HotTenant, 'buckets' | 'source'>;
}

/** Pure decision logic (unit-tested): rates in, decisions out; keeps the streaks. */
export class HotDecider {
  private readonly over = new Map<string, number>();
  private readonly under = new Map<string, number>();

  constructor(private readonly c: Pick<HotDetectConfig, 'share' | 'partitionCapacityEps' | 'eventsPerS' | 'detectFor' | 'unsaltFor'>) {}

  /** The rate above which a tenant counts as hot (Infinity when both limits are off). */
  threshold(): number {
    const limits: number[] = [];
    if (this.c.share > 0 && this.c.partitionCapacityEps > 0) limits.push(this.c.share * this.c.partitionCapacityEps);
    if (this.c.eventsPerS > 0) limits.push(this.c.eventsPerS);
    return limits.length ? Math.min(...limits) : Infinity;
  }

  /** One interval. `rates`: tenant -> events/s (a tenant missing = 0). `hot`: the current hot list. */
  step(rates: Map<string, number>, hot: Map<string, Pick<HotTenant, 'buckets' | 'source'>>): Decision[] {
    const th = this.threshold();
    const out: Decision[] = [];
    const tenants = new Set([...rates.keys(), ...hot.keys(), ...this.over.keys(), ...this.under.keys()]);
    for (const t of tenants) {
      const rate = rates.get(t) ?? 0;
      const row = hot.get(t);
      if (row?.source === 'manual') {
        this.over.delete(t);
        this.under.delete(t);
        continue;
      }
      if (!row) {
        this.under.delete(t);
        const n = rate > th ? (this.over.get(t) ?? 0) + 1 : 0;
        if (n === 0) this.over.delete(t);
        else this.over.set(t, n);
        if (n >= this.c.detectFor) {
          out.push({ tenantId: t, action: 'salt', rate, threshold: th, intervals: n });
          this.over.delete(t);
        }
      } else {
        this.over.delete(t);
        const n = rate < th / 2 ? (this.under.get(t) ?? 0) + 1 : 0;
        if (n === 0) this.under.delete(t);
        else this.under.set(t, n);
        if (n >= this.c.unsaltFor) {
          out.push({ tenantId: t, action: 'unsalt', rate, threshold: th, intervals: n });
          this.under.delete(t);
        }
      }
    }
    return out;
  }

  /** Forget every streak (lost the lease). */
  reset(): void {
    this.over.clear();
    this.under.clear();
  }

  streaks() {
    return { over: Object.fromEntries(this.over), under: Object.fromEntries(this.under) };
  }
}

// -------------------------------------------------------------------------------------------------- rate sources
export interface RateSource {
  readonly name: string;
  /** tenant -> events/s; null = no reading yet (first sample of a delta source). */
  rates(): Promise<Map<string, number> | null>;
}

export class PrometheusRateSource implements RateSource {
  readonly name = 'prometheus';
  constructor(private readonly url: string, private readonly query: string, private readonly fetchFn: typeof fetch = fetch) {}

  async rates(): Promise<Map<string, number>> {
    const u = new URL('/api/v1/query', this.url);
    u.searchParams.set('query', this.query);
    const r = await this.fetchFn(u, { signal: AbortSignal.timeout(5_000) });
    if (!r.ok) throw new Error(`prometheus ${r.status}`);
    const body = (await r.json()) as { status: string; data?: { resultType: string; result: { metric: Record<string, string>; value: [number, string] }[] } };
    if (body.status !== 'success' || body.data?.resultType !== 'vector') throw new Error(`prometheus: unexpected answer (${body.status}, ${body.data?.resultType})`);
    const out = new Map<string, number>();
    for (const s of body.data.result) {
      const t = s.metric.tenant;
      const v = Number(s.value[1]);
      if (!t || t === '__other__' || !Number.isFinite(v)) continue;
      out.set(t, (out.get(t) ?? 0) + v);
    }
    return out;
  }
}

/** The part of ioredis the usage source needs. */
export interface UsageRedis {
  scan(cursor: string, ...args: (string | number)[]): Promise<[string, string[]]>;
  hget(key: string, field: string): Promise<string | null>;
}

const usageDay = (ms: number) => new Date(ms).toISOString().slice(0, 10).replaceAll('-', '');
const USAGE_RE = /^usage:\{(.+)\}:(\d{8})$/; // packages/ratelimit usageKey

export class RedisUsageRateSource implements RateSource {
  readonly name = 'redis';
  private last: { at: number; day: string; counts: Map<string, number> } | null = null;

  constructor(private readonly redis: UsageRedis, private readonly clock: () => number = Date.now) {}

  private async read(day: string): Promise<Map<string, number>> {
    const counts = new Map<string, number>();
    let cursor = '0';
    do {
      const [next, keys] = await this.redis.scan(cursor, 'MATCH', `usage:{*}:${day}`, 'COUNT', 1000);
      cursor = next;
      for (const k of keys) {
        const m = USAGE_RE.exec(k);
        if (!m || m[2] !== day) continue;
        counts.set(m[1], Number((await this.redis.hget(k, 'allowed')) ?? 0));
      }
    } while (cursor !== '0');
    return counts;
  }

  async rates(): Promise<Map<string, number> | null> {
    const at = this.clock();
    const day = usageDay(at);
    const counts = await this.read(day);
    const prev = this.last;
    this.last = { at, day, counts };
    if (!prev || at <= prev.at) return null;
    const dt = (at - prev.at) / 1000;
    const out = new Map<string, number>();
    for (const [t, n] of counts) {
      // a new UTC day starts a new counter: its whole value happened since midnight, within this interval or so
      const before = prev.day === day ? (prev.counts.get(t) ?? 0) : 0;
      out.set(t, Math.max(0, n - before) / dt);
    }
    return out;
  }
}

// ------------------------------------------------------------------------------------------------------- the loop
export class HotDetectMetrics {
  readonly hot: Gauge<string>;
  readonly decisions: Counter<string>;
  readonly leader: Gauge<string>;
  constructor(registry: Registry) {
    const registers = [registry];
    this.hot = new Gauge({ name: 'ep_hot_tenants', help: 'Tenants in the hot list (salted events.raw keys), by source (auto | manual).', labelNames: ['source'], registers });
    this.decisions = new Counter({ name: 'ep_hot_detect_decisions_total', help: 'Hot detector decisions: salt | unsalt (written), noop (already so), error (write failed), skipped (no rate reading).', labelNames: ['decision'], registers });
    this.leader = new Gauge({ name: 'ep_hot_detect_leader', help: '1 when this tenant-migrator holds the hot-detector lease.', registers });
  }
}

export class HotDetector {
  readonly decider: HotDecider;
  private readonly hot: HotTenants;
  private readonly lease: LeaderLease;
  private timer?: NodeJS.Timeout;
  private running: Promise<void> | null = null;
  private stopped = false;
  private lastRun: { at: string; leader: boolean; tenants?: number; decisions?: Decision[]; error?: string } | null = null;
  private readonly recent: (Decision & { at: string; result: string })[] = [];

  constructor(
    private readonly c: HotDetectConfig,
    directory: DirectoryStore,
    private readonly source: RateSource,
    owner: string,
    private readonly metrics: HotDetectMetrics,
    private readonly log: (l: string) => void = () => undefined,
  ) {
    this.decider = new HotDecider(c);
    this.hot = new HotTenants(directory);
    this.lease = new LeaderLease(directory, 'hot-detector', owner, c.leaseMs);
  }

  start(): void {
    if (this.timer || !this.c.enabled) return;
    this.timer = setInterval(() => void this.tick(), this.c.intervalMs);
    this.timer.unref?.();
    void this.tick();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    clearInterval(this.timer);
    await this.running;
    if (this.lease.held) await this.lease.release().catch(() => undefined);
  }

  /** One interval (exported for tests): lease, rates, decisions, writes. Never throws. */
  tick(): Promise<void> {
    if (this.running || this.stopped) return this.running ?? Promise.resolve();
    this.running = this.run().finally(() => {
      this.running = null;
    });
    return this.running;
  }

  private async run(): Promise<void> {
    const at = new Date().toISOString();
    try {
      const wasLeader = this.lease.held;
      const l = await this.lease.acquire();
      this.metrics.leader.set(l.held ? 1 : 0);
      if (!l.held) {
        if (wasLeader) this.log(`[hot-detector] lost the lease to ${l.owner}`);
        this.decider.reset();
        this.lastRun = { at, leader: false };
        return;
      }
      if (!wasLeader) this.log(`[hot-detector] leader (token ${l.token}), threshold ${this.decider.threshold()} ev/s, source ${this.source.name}`);
      const list = await this.hot.list();
      this.metrics.hot.labels('auto').set(list.filter((h) => h.source === 'auto').length);
      this.metrics.hot.labels('manual').set(list.filter((h) => h.source === 'manual').length);
      const rates = await this.source.rates();
      if (!rates) {
        this.metrics.decisions.labels('skipped').inc();
        this.lastRun = { at, leader: true, error: 'first sample of a delta source' };
        return;
      }
      const decisions = this.decider.step(rates, new Map(list.map((h) => [h.tenantId, h])));
      for (const d of decisions) await this.apply(d, at);
      this.lastRun = { at, leader: true, tenants: rates.size, decisions };
    } catch (e) {
      this.metrics.decisions.labels('skipped').inc();
      const msg = (e as Error).message;
      // logged when the error changes (an unreachable Prometheus would otherwise log every interval)
      if (this.lastRun?.error !== msg) this.log(`[hot-detector] interval skipped: ${msg}`);
      this.lastRun = { at, leader: this.lease.held, error: msg };
    }
  }

  private async apply(d: Decision, at: string): Promise<void> {
    const reason = { rate_eps: Math.round(d.rate * 10) / 10, threshold_eps: d.threshold, intervals: d.intervals, interval_ms: this.c.intervalMs };
    let result: string;
    try {
      if (d.action === 'salt') {
        const r = await this.hot.set(d.tenantId, this.c.defaultBuckets, 'auto', 'hot-detector', reason);
        result = r.hot ? 'salt' : 'noop';
      } else {
        const r = await this.hot.unset(d.tenantId, 'hot-detector', { onlySource: 'auto', reason });
        result = r.removed ? 'unsalt' : 'noop';
      }
      if (result !== 'noop') this.log(`[hot-detector] ${result} ${d.tenantId}: ${reason.rate_eps} ev/s vs threshold ${d.threshold} for ${d.intervals} interval(s)`);
    } catch (e) {
      result = 'error';
      this.log(`[hot-detector] ${d.action} ${d.tenantId} failed: ${(e as Error).message}`);
    }
    this.metrics.decisions.labels(result).inc();
    this.recent.unshift({ ...d, at, result });
    this.recent.length = Math.min(this.recent.length, 20);
  }

  describe() {
    return {
      enabled: this.c.enabled,
      leader: this.lease.held,
      source: this.source.name,
      threshold_eps: this.decider.threshold(),
      config: { interval_ms: this.c.intervalMs, share: this.c.share, partition_capacity_eps: this.c.partitionCapacityEps, events_per_s: this.c.eventsPerS, detect_for: this.c.detectFor, unsalt_for: this.c.unsaltFor, default_buckets: this.c.defaultBuckets },
      streaks: this.decider.streaks(),
      last_run: this.lastRun,
      recent: this.recent,
    };
  }
}
