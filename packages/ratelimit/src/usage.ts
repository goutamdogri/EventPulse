// S5-F3 (step 5): durable per-tenant usage counters, queryable without Prometheus.
//
//   usage:{tenant}:<yyyymmdd>  hash  allowed | denied | payload   (UTC day, TTL 35 days)
//
// Written by ingest-api off the request path: record() only adds to a map; flush() (every 100 ms) sends one pipeline
// of HINCRBY + EXPIRE. Counts that cannot be written (Redis down) are dropped and reported, never retried forever and
// never on the request path. Read by admin-api (GET /v1/admin/tenants/:tenant/usage).
import type { Redis } from 'ioredis';

export const USAGE_FIELDS = ['allowed', 'denied', 'payload'] as const;
export type UsageField = (typeof USAGE_FIELDS)[number];
export type UsageCounts = Record<UsageField, number>;

/** 35 days: a month of history plus margin. */
export const USAGE_TTL_S = 35 * 86_400;
export const USAGE_MAX_DAYS = 35;

/** UTC day of an epoch-ms time: 20261203. */
export const usageDay = (ms: number) => new Date(ms).toISOString().slice(0, 10).replaceAll('-', '');
/** Same hash tag as the limiter keys: a tenant's keys stay on one slot. */
export const usageKey = (tenant: string, day: string) => `usage:{${tenant}}:${day}`;

const zero = (): UsageCounts => ({ allowed: 0, denied: 0, payload: 0 });

export interface UsageRecorderOptions {
  flushMs?: number;
  /** Pending tenant-days kept between flushes; beyond it new tenants' counts are dropped (and counted). */
  maxPending?: number;
  clock?: () => number;
  onFlushError?: (e: unknown, droppedCounts: number) => void;
}

export interface UsageStats {
  flushes: number;
  flushErrors: number;
  /** Increments written to Redis / dropped (flush failed or pending map full). */
  written: number;
  dropped: number;
}

export class UsageRecorder {
  private pending = new Map<string, UsageCounts>();
  private timer: NodeJS.Timeout | null = null;
  private flushing: Promise<void> | null = null;
  readonly stats: UsageStats = { flushes: 0, flushErrors: 0, written: 0, dropped: 0 };
  private readonly flushMs: number;
  private readonly maxPending: number;
  private readonly clock: () => number;

  constructor(
    private readonly redis: Redis,
    private readonly o: UsageRecorderOptions = {},
  ) {
    this.flushMs = o.flushMs ?? 100;
    this.maxPending = o.maxPending ?? 10_000;
    this.clock = o.clock ?? Date.now;
  }

  /** O(1), synchronous, never throws: safe on the request path. */
  record(tenant: string, field: UsageField, n = 1): void {
    const key = usageKey(tenant, usageDay(this.clock()));
    let c = this.pending.get(key);
    if (!c) {
      if (this.pending.size >= this.maxPending) {
        this.stats.dropped += n;
        return;
      }
      c = zero();
      this.pending.set(key, c);
    }
    c[field] += n;
  }

  start(): this {
    if (!this.timer) {
      this.timer = setInterval(() => void this.flush(), this.flushMs);
      this.timer.unref();
    }
    return this;
  }

  /** One pipeline for everything pending. Concurrent calls share the flush in progress. */
  flush(): Promise<void> {
    if (this.flushing) return this.flushing;
    if (this.pending.size === 0) return Promise.resolve();
    const batch = this.pending;
    this.pending = new Map();
    this.flushing = this.write(batch).finally(() => {
      this.flushing = null;
    });
    return this.flushing;
  }

  private async write(batch: Map<string, UsageCounts>): Promise<void> {
    let n = 0;
    const p = this.redis.pipeline();
    for (const [key, c] of batch) {
      for (const f of USAGE_FIELDS) {
        if (c[f] > 0) {
          p.hincrby(key, f, c[f]);
          n += c[f];
        }
      }
      p.expire(key, USAGE_TTL_S);
    }
    this.stats.flushes++;
    try {
      const res = await p.exec();
      const failed = res?.find(([err]) => err);
      if (!res || failed) throw failed?.[0] ?? new Error('pipeline aborted');
      this.stats.written += n;
    } catch (e) {
      this.stats.flushErrors++;
      this.stats.dropped += n;
      this.o.onFlushError?.(e, n);
    }
  }

  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    await this.flushing;
    await this.flush();
  }
}

export interface UsageDay extends UsageCounts {
  /** YYYY-MM-DD (UTC). */
  date: string;
}

export interface UsageReport {
  tenant: string;
  from: string;
  to: string;
  days: UsageDay[];
  totals: UsageCounts;
}

const DAY_MS = 86_400_000;
const ISO_DAY = /^\d{4}-\d{2}-\d{2}$/;

export class UsageRangeError extends Error {}

/** Validates an inclusive YYYY-MM-DD range (default: the 7 days up to today, UTC), at most USAGE_MAX_DAYS days. */
export function usageRange(from: string | undefined, to: string | undefined, now = Date.now()): { from: number; to: number } {
  const parse = (s: string, what: string) => {
    if (!ISO_DAY.test(s)) throw new UsageRangeError(`${what} must be YYYY-MM-DD`);
    const t = Date.parse(`${s}T00:00:00Z`);
    if (!Number.isFinite(t) || new Date(t).toISOString().slice(0, 10) !== s) throw new UsageRangeError(`${what} is not a date`);
    return t;
  };
  const today = Math.floor(now / DAY_MS) * DAY_MS;
  const t = to ? parse(to, 'to') : today;
  const f = from ? parse(from, 'from') : t - 6 * DAY_MS;
  if (f > t) throw new UsageRangeError('from is after to');
  if ((t - f) / DAY_MS + 1 > USAGE_MAX_DAYS) throw new UsageRangeError(`at most ${USAGE_MAX_DAYS} days (counters are kept ${USAGE_MAX_DAYS} days)`);
  return { from: f, to: t };
}

/** One pipeline of HGETALL per day; missing days are zeros. */
export async function readUsage(redis: Redis, tenant: string, range: { from: number; to: number }): Promise<UsageReport> {
  const days: number[] = [];
  for (let t = range.from; t <= range.to; t += DAY_MS) days.push(t);
  const p = redis.pipeline();
  for (const t of days) p.hgetall(usageKey(tenant, usageDay(t)));
  const res = (await p.exec()) ?? [];
  const totals = zero();
  const out: UsageDay[] = days.map((t, i) => {
    const [err, h] = res[i] ?? [new Error('no reply'), null];
    if (err) throw err;
    const row = h as Record<string, string>;
    const d: UsageDay = { date: new Date(t).toISOString().slice(0, 10), ...zero() };
    for (const f of USAGE_FIELDS) {
      d[f] = Number(row?.[f] ?? 0);
      totals[f] += d[f];
    }
    return d;
  });
  const iso = (t: number) => new Date(t).toISOString().slice(0, 10);
  return { tenant, from: iso(range.from), to: iso(range.to), days: out, totals };
}
