// The two-level (lease) limiter (S5-F2, step 3b). Each node takes BLOCKS of tokens from the tenant's shared token
// bucket (lease.lua, the same rl:tb:{tenant} hash as the direct token bucket) and spends them locally, without Redis.
//
//   consume(t, spec, cost)
//     local balance >= cost                       -> allowed (no Redis call)
//     last lease came back short, refill due at X -> denied, Retry-After X - now, no Redis call; at X one lease
//                                                    for a whole block (one call per lease even when saturated)
//     otherwise                                   -> lease.lua: take min(want, available); one call in flight per
//                                                    tenant (single-flight), waiters re-check the balance after it
//
//   want   = max(lease size, cost - balance), at most the burst
//   size   = LEASE_SIZE, or adaptive: ceil(observed local rate x LEASE_TARGET_MS), clamped to [1, burst / nodes]
//   expiry = leased tokens unused after LEASE_TTL_MS are dropped, never returned
//
// Bounds (documented in ADR 0015, tested in test/lease.int-spec.ts):
//   over-admission  every spent token came out of the bucket, but a node may hold up to one lease when an interval
//                   starts: allowed in any interval T <= rate x T + burst + nodes x (LEASE_SIZE + maxCost - 1)
//   under-admission tokens held by a node that dies, or that expire unused, are lost until the bucket refills
//   Redis calls     ~ requests / LEASE_SIZE while tokens are available; denials are mostly local
import type { Redis } from 'ioredis';
import { asRouter, routingKeyOf, scriptOn } from '@eventpulse/redis';
import type { RedisRouter, ScriptDef } from '@eventpulse/redis';
import { scriptDef } from './lua.js';
import { MemoryTokenBucket } from './memory/algorithms.js';
import type { LimiterMetrics } from './metrics.js';
import { LimitSpecError, checkCost, limiterKey, tokenParams } from './params.js';
import type { TokenParams } from './params.js';
import type { Clock, Decision, LimitSpec, RateLimiter } from './types.js';

export interface LeaseGrant {
  granted: number;
  /** Whole tokens left in the shared bucket. */
  remaining: number;
  /** 0 when granted >= need; else ms until the bucket holds the rest of `need`. */
  retryMs: number;
  /** ms until the bucket is full. */
  resetMs: number;
  /** 0 when granted = want; else ms until the bucket holds the rest of `want` (when to lease again). */
  refillMs: number;
}

/** Where leases come from: lease.lua on Redis, or the in-memory twin (unit tests). */
export interface LeaseSource {
  take(bucketKey: string, p: TokenParams, want: number, need: number, now: number): Promise<LeaseGrant>;
}

export class RedisLeaseSource implements LeaseSource {
  private readonly router: RedisRouter;
  private readonly name: string;
  private readonly def: ScriptDef;
  /**
   * test = the test variant (the `now` argument is honoured); production uses Redis TIME and ignores it.
   * Stage 6: a RingRedis routes the bucket by its {tenant} tag (the same node as the direct token bucket).
   */
  constructor(redis: Redis | RedisRouter, private readonly o: { test?: boolean } = {}) {
    this.name = o.test ? 'rl_lease_test' : 'rl_lease';
    this.def = scriptDef('lease', o.test ? 'test' : 'prod');
    this.router = asRouter(redis);
  }
  async take(bucketKey: string, p: TokenParams, want: number, need: number, now: number): Promise<LeaseGrant> {
    const args: number[] = [p.rateMilli, p.burst, want, need];
    if (this.o.test) args.push(now);
    const rk = routingKeyOf(bucketKey);
    const moving = this.router.prepareWrite(rk, () => [bucketKey]);
    if (moving) await moving;
    const r = (await scriptOn(this.router.clientFor(rk), this.name, this.def)([bucketKey], args)) as number[];
    return { granted: Number(r[0]), remaining: Number(r[1]), retryMs: Number(r[2]), resetMs: Number(r[3]), refillMs: Number(r[4]) };
  }
}

export class MemoryLeaseSource implements LeaseSource {
  readonly calls: { key: string; want: number; need: number; now: number }[] = [];
  constructor(readonly bucket = new MemoryTokenBucket()) {}
  async take(bucketKey: string, p: TokenParams, want: number, need: number, now: number): Promise<LeaseGrant> {
    this.calls.push({ key: bucketKey, want, need, now });
    const [granted, remaining, retryMs, resetMs, refillMs] = this.bucket.lease(bucketKey, p, want, need, now);
    return { granted, remaining, retryMs, resetMs, refillMs };
  }
}

export type LeaseSize = number | { targetMs: number; nodes: number };

export interface LeaseLimiterOptions {
  source: LeaseSource;
  /** LEASE_SIZE (default 10), or adaptive { targetMs: LEASE_TARGET_MS, nodes: LEASE_NODES }. */
  size?: LeaseSize;
  /** LEASE_TTL_MS: leased tokens unused after this are dropped (default 1000). */
  ttlMs?: number;
  clock?: Clock;
  /** Tenants tracked at most (default 100 000); the oldest state is dropped first (its tokens are lost). */
  maxKeys?: number;
  metrics?: LimiterMetrics;
}

interface TenantLease {
  balance: number;
  expiresAt: number;
  /** The last lease came back short: do not lease again before the bucket holds a full lease (its refill). */
  nextLeaseAt: number;
  resetMs: number;
  /** Units consumed per second, exponentially weighted (tau 1 s): the adaptive lease size. */
  rate: number;
  lastAt: number;
  inflight?: Promise<void>;
}

const TAU_MS = 1_000;
const MAX_PASSES = 1_000;

export class LeaseLimiter implements RateLimiter {
  readonly algorithm = 'lease' as const;
  private readonly state = new Map<string, TenantLease>();
  private readonly clock: Clock;
  private readonly ttl: number;
  private readonly size: LeaseSize;
  /** Counters for tests and the bench (also exported as metrics). */
  readonly stats = { requests: 0, leaseCalls: 0, granted: 0, localHits: 0, localDenials: 0, expired: 0 };

  constructor(private readonly o: LeaseLimiterOptions) {
    this.clock = o.clock ?? { now: () => Date.now() };
    this.ttl = o.ttlMs ?? 1_000;
    this.size = o.size ?? 10;
    if (typeof this.size === 'number' ? !(Number.isInteger(this.size) && this.size >= 1) : !(this.size.targetMs > 0 && this.size.nodes >= 1)) {
      throw new LimitSpecError(`bad lease size ${JSON.stringify(this.size)}`);
    }
  }

  /** The lease size for this tenant now (before the need is added). */
  leaseSizeFor(s: Pick<TenantLease, 'rate'>, burst: number): number {
    if (typeof this.size === 'number') return Math.min(this.size, burst);
    const cap = Math.max(1, Math.floor(burst / this.size.nodes));
    return Math.min(cap, Math.max(1, Math.ceil((s.rate * this.size.targetMs) / 1_000)));
  }

  async consume(key: string, spec: LimitSpec, cost = 1): Promise<Decision> {
    checkCost(cost);
    const p = tokenParams(spec);
    this.stats.requests++;
    const bucketKey = limiterKey('token', key);
    const m = this.o.metrics;
    if (cost > p.burst) return this.decide(false, 0, -1, p.burst, 0, 'impossible');
    const s = this.tenant(key);
    this.observe(s, cost);
    // Every lease either grants >= 1 token (progress for some waiter) or marks the bucket empty for this need (the
    // next pass denies locally), so this ends; the ceiling is only a guard against a misbehaving source.
    for (let attempt = 0; attempt < MAX_PASSES; attempt++) {
      const now = this.clock.now();
      if (s.balance > 0 && now >= s.expiresAt) {
        this.stats.expired += s.balance;
        m?.leaseExpired.inc(s.balance);
        s.balance = 0;
      }
      if (s.balance >= cost) {
        s.balance -= cost;
        this.stats.localHits++;
        m?.leaseLocalHits.labels('allowed').inc();
        return this.decide(true, s.balance, 0, p.burst, s.resetMs);
      }
      const need = cost - s.balance;
      if (now < s.nextLeaseAt) {
        // The bucket was short at the last lease: wait for a whole lease instead of one call per refilled token.
        // Retry-After = when this node leases again (honest for this node; at most one lease's refill time).
        this.stats.localDenials++;
        m?.leaseLocalHits.labels('denied').inc();
        return this.decide(false, s.balance, s.nextLeaseAt - now, p.burst, s.resetMs);
      }
      if (s.inflight) {
        await s.inflight; // someone is already leasing for this tenant: re-check what it brought
        continue;
      }
      const want = Math.min(p.burst, Math.max(this.leaseSizeFor(s, p.burst), need));
      s.inflight = this.lease(s, bucketKey, p, want, need, now).finally(() => {
        s.inflight = undefined;
      });
      await s.inflight;
    }
    // A source that keeps granting 0 without a refill time: deny briefly instead of looping on Redis.
    return this.decide(false, s.balance, 1, p.burst, s.resetMs);
  }

  private async lease(s: TenantLease, bucketKey: string, p: TokenParams, want: number, need: number, now: number) {
    const m = this.o.metrics;
    this.stats.leaseCalls++;
    let g: LeaseGrant;
    try {
      g = await this.o.source.take(bucketKey, p, want, need, now);
    } catch (e) {
      m?.leaseRequests.labels('error').inc();
      throw e;
    }
    m?.leaseRequests.labels(g.granted >= want ? 'full' : g.granted > 0 ? 'partial' : 'empty').inc();
    this.stats.granted += g.granted;
    m?.leaseGranted.inc(g.granted);
    const at = this.clock.now();
    s.balance += g.granted;
    s.expiresAt = at + this.ttl;
    s.resetMs = g.resetMs;
    // Any short lease (granted < want): spend what came, then wait until a whole lease has refilled.
    s.nextLeaseAt = g.refillMs > 0 ? now + g.refillMs : 0;
  }

  private observe(s: TenantLease, cost: number) {
    const now = this.clock.now();
    s.rate = s.rate * Math.exp(-Math.max(0, now - s.lastAt) / TAU_MS) + cost;
    s.lastAt = now;
  }

  private tenant(key: string): TenantLease {
    let s = this.state.get(key);
    if (!s) {
      s = { balance: 0, expiresAt: 0, nextLeaseAt: 0, resetMs: 0, rate: 0, lastAt: this.clock.now() };
      this.state.set(key, s);
      const max = this.o.maxKeys ?? 100_000;
      while (this.state.size > max) this.state.delete(this.state.keys().next().value as string);
    }
    return s;
  }

  private decide(allowed: boolean, remaining: number, retryAfterMs: number, limit: number, resetMs: number, label?: 'impossible'): Decision {
    this.o.metrics?.decisions.labels('lease', label ?? (allowed ? 'allowed' : 'denied'), 'lease').inc();
    return { allowed, remaining, retryAfterMs, limit, resetMs, source: 'lease' };
  }

  /** The local balance of a tenant (tests, debug). */
  balance(key: string): number {
    return this.state.get(key)?.balance ?? 0;
  }

  async close(): Promise<void> {
    this.state.clear();
  }
}

export interface LeaseEnvConfig {
  mode: 'direct' | 'lease';
  size: LeaseSize;
  ttlMs: number;
}

function num(env: Record<string, string | undefined>, k: string, d: number, min: number): number {
  const v = env[k];
  if (v === undefined || v === '') return d;
  const n = Number(v);
  if (!Number.isFinite(n) || n < min) throw new Error(`${k} must be a number >= ${min}, got "${v}"`);
  return n;
}

/** LIMITER_MODE direct (default) | lease; LEASE_SIZE (10) or LEASE_TARGET_MS + LEASE_NODES; LEASE_TTL_MS (1000). */
export function leaseConfigFromEnv(env: Record<string, string | undefined> = process.env): LeaseEnvConfig {
  const mode = env.LIMITER_MODE || 'direct';
  if (mode !== 'direct' && mode !== 'lease') throw new Error(`LIMITER_MODE must be direct or lease, got "${mode}"`);
  const target = num(env, 'LEASE_TARGET_MS', 0, 0);
  const size: LeaseSize = target > 0 ? { targetMs: target, nodes: Math.floor(num(env, 'LEASE_NODES', 1, 1)) } : Math.floor(num(env, 'LEASE_SIZE', 10, 1));
  return { mode, size, ttlMs: num(env, 'LEASE_TTL_MS', 1_000, 1) };
}
