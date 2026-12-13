// S5-F4 (step 6): the limiter's failure policy (ADR 0016). ResilientLimiter wraps the Redis limiter (direct or lease):
//
//   timeout budget   the hot Redis client's commandTimeout = LIMITER_TIMEOUT_MS (5 ms), no retries, no offline queue
//   breaker          opens after LIMITER_BREAKER_FAILURES (5) consecutive failures or > 50 % errors in 10 s (at
//                    least 20 calls); while open Redis is not called at all; one probe every LIMITER_BREAKER_PROBE_MS
//   policy           what a request gets when Redis did not answer (timeout, connection error, breaker open):
//                      open    allow                                         Decision.source = failopen
//                      closed  LimiterUnavailableError -> 503 + Retry-After  (load shedding, not tenant policy)
//                      local   an in-memory token bucket per tenant at rate x fraction, burst x fraction
//                              (fraction = 1 / LIMITER_EXPECTED_NODES); its state is dropped when Redis answers again
//
// A bad spec or cost (LimitSpecError) is a caller bug: it is rethrown, never a fallback, and never opens the breaker.
//
// Stage 6 (step 5a): with the limiter on a Redis ring, `partitionOf(key)` names the ring node of a key and every node
// gets its own breaker: a dead node sends only ITS tenants to the failure policy, the others keep their exact limits.
// The local fallback's buckets are dropped once no partition is degraded any more.
//
// Limiter failure policy and lease environment (S5-F4, S5-F2; Stage 7 config docs):
//   LIMITER_TIMEOUT_MS           budget of one limiter Redis call before the failure policy applies (default 5)
//   LIMITER_BREAKER_FAILURES     consecutive failures that open the limiter breaker (default 5)
//   LIMITER_BREAKER_ERROR_RATE   error rate over the window that opens it (default 0.5)
//   LIMITER_BREAKER_WINDOW_MS    error-rate window (default 10000)
//   LIMITER_BREAKER_MIN_CALLS    calls in the window before the rate counts (default 20)
//   LIMITER_BREAKER_PROBE_MS     open breaker: one probe call every this many ms (default 1000)
//   LIMITER_EXPECTED_NODES       nodes sharing a tenant's limit; the local fallback enforces 1 / this (default 3)
//   LIMITER_LOCAL_FRACTION       the local fallback's share of the limit (default 1 / LIMITER_EXPECTED_NODES)
//   LIMITER_FAILCLOSED_RETRY_S   Retry-After of a 503 limiter_unavailable under the closed policy (default 1)
//   LEASE_TTL_MS                 LIMITER_MODE=lease: a lease expires after this (default 1000)
//   LEASE_TARGET_MS              LIMITER_MODE=lease: size leases to last about this long at the current rate (default 0 = LEASE_SIZE)
import { CircuitBreaker } from '@eventpulse/retry';
import type { BreakerState } from '@eventpulse/retry';
import { LimitSpecError } from './params.js';
import { MemoryLimiter } from './limiters.js';
import type { LimiterMetrics } from './metrics.js';
import type { Clock, Decision, LimitSpec, LimiterKind, RateLimiter } from './types.js';
import { configError } from '@eventpulse/lifecycle';

export const FAILURE_POLICIES = ['open', 'closed', 'local'] as const;
export type FailurePolicy = (typeof FAILURE_POLICIES)[number];
export type FallbackReason = 'timeout' | 'conn' | 'breaker_open';

/** The 503 of `closed`: the limiter's dependency failed; nothing about the tenant. */
export class LimiterUnavailableError extends Error {
  readonly name = 'LimiterUnavailableError';
  constructor(
    readonly reason: FallbackReason,
    readonly retryAfterS: number,
  ) {
    super(`rate limiter unavailable (${reason})`);
  }
}

export interface ResilientConfig {
  policy: FailurePolicy;
  /** Redis command timeout of the limiter client (the hot-path budget). */
  timeoutMs: number;
  breakerFailures: number;
  breakerProbeMs: number;
  /** Error-rate rule of the breaker. */
  breakerErrorRate: number;
  breakerWindowMs: number;
  breakerMinCalls: number;
  failClosedRetryS: number;
  /** Share of each tenant's limit this node enforces alone (local policy). */
  localFraction: number;
}

export interface ResilientOptions extends ResilientConfig {
  /** Label of this limiter in metrics: ingest, actions, ... */
  name: string;
  metrics?: LimiterMetrics;
  clock?: Clock;
  /** Tenants kept by the local fallback (bounded memory). */
  localMaxKeys?: number;
  /** Stage 6: the ring node of a key (RingRedis.nodeFor): one breaker per node. Absent: one breaker. */
  partitionOf?: (key: string) => string;
}

const WORST: BreakerState[] = ['closed', 'half-open', 'open'];

const BREAKER_GAUGE: Record<BreakerState, number> = { closed: 0, 'half-open': 1, open: 2 };

/** ioredis: "Command timed out" (commandTimeout); anything else (closed stream, refused, no offline queue) is conn. */
export function fallbackReason(e: unknown): FallbackReason {
  return /timed? ?out/i.test(String((e as Error)?.message ?? e)) ? 'timeout' : 'conn';
}

/** The local share of a tenant's limit: rate x f (>= 0.001), burst x f rounded down (>= 1). */
export function localSpec(spec: LimitSpec, fraction: number): LimitSpec {
  return {
    ...spec,
    ratePerS: Math.max(0.001, Math.round(spec.ratePerS * fraction * 1000) / 1000),
    burst: Math.max(1, Math.floor(spec.burst * fraction)),
  };
}

export class ResilientLimiter implements RateLimiter {
  /** The breaker of the whole limiter, or (partitioned) of the first partition: use breakerState() for the worst. */
  readonly breaker: CircuitBreaker;
  private readonly breakers = new Map<string, CircuitBreaker>();
  private local: MemoryLimiter | null = null;
  private readonly clock: Clock;
  /** Partitions that fell back since Redis last answered there. */
  private readonly degradedParts = new Set<string>();

  constructor(
    readonly inner: RateLimiter,
    readonly o: ResilientOptions,
  ) {
    this.clock = o.clock ?? { now: () => Date.now() };
    o.metrics?.breakerState.labels(o.name).set(0);
    this.breaker = this.breakerOf('*');
  }

  private breakerOf(part: string): CircuitBreaker {
    let b = this.breakers.get(part);
    if (!b) {
      const o = this.o;
      b = new CircuitBreaker(o.breakerFailures, o.breakerProbeMs, () => this.clock.now(), {
        errorRate: o.breakerErrorRate > 0 ? { threshold: o.breakerErrorRate, windowMs: o.breakerWindowMs, minCalls: o.breakerMinCalls } : undefined,
        onStateChange: () => o.metrics?.breakerState.labels(o.name).set(BREAKER_GAUGE[this.breakerState()]),
      });
      this.breakers.set(part, b);
    }
    return b;
  }

  /** The worst breaker state over every partition (the gauge and /readyz). */
  breakerState(): BreakerState {
    let w = 0;
    for (const b of this.breakers.values()) w = Math.max(w, WORST.indexOf(b.state()));
    return WORST[w];
  }

  /** Per partition (ring node): breaker states, for /debug. */
  breakerStates(): Record<string, BreakerState> {
    return Object.fromEntries([...this.breakers].map(([p, b]) => [p, b.state()]));
  }

  private partOf(key: string): string {
    if (!this.o.partitionOf) return '*';
    try {
      return this.o.partitionOf(key);
    } catch {
      return '*'; // an empty ring: inner.consume fails the same way, counted on the shared breaker
    }
  }

  get algorithm(): LimiterKind {
    return this.inner.algorithm;
  }

  get policy(): FailurePolicy {
    return this.o.policy;
  }

  /** Redis is being used (breaker closed, no fallback since the last success). */
  get healthy(): boolean {
    return this.degradedParts.size === 0 && this.breakerState() === 'closed';
  }

  async consume(key: string, spec: LimitSpec, cost = 1): Promise<Decision> {
    const part = this.partOf(key);
    const breaker = this.breakerOf(part);
    if (!breaker.tryAcquire()) return this.fallback(part, key, spec, cost, 'breaker_open');
    const t0 = performance.now();
    let d: Decision;
    try {
      d = await this.inner.consume(key, spec, cost);
    } catch (e) {
      if (e instanceof LimitSpecError) {
        breaker.onSuccess(); // Redis was not at fault; release a probe slot if this was one
        throw e;
      }
      breaker.onFailure();
      return this.fallback(part, key, spec, cost, fallbackReason(e));
    }
    this.o.metrics?.redisRtt.labels(this.o.name).observe((performance.now() - t0) / 1000);
    breaker.onSuccess();
    if (this.degradedParts.delete(part) && this.degradedParts.size === 0) {
      this.local = null; // Redis is the truth again everywhere; the local counts were only a stand-in
    }
    return d;
  }

  private fallback(part: string, key: string, spec: LimitSpec, cost: number, reason: FallbackReason): Decision {
    this.degradedParts.add(part);
    this.o.metrics?.fallbacks.labels(this.o.policy, reason).inc();
    switch (this.o.policy) {
      case 'open':
        this.o.metrics?.decisions.labels(this.algorithm, 'allowed', 'failopen').inc();
        // remaining -1: unknown (no RateLimit-Remaining header is sent)
        return { allowed: true, remaining: -1, retryAfterMs: 0, limit: spec.burst, resetMs: 0, source: 'failopen' };
      case 'closed':
        throw new LimiterUnavailableError(reason, this.o.failClosedRetryS);
      case 'local': {
        this.local ??= new MemoryLimiter('token', { clock: this.clock, maxKeys: this.o.localMaxKeys ?? 100_000, metrics: this.o.metrics, source: 'local' });
        return this.local.consumeSync(key, localSpec(spec, this.o.localFraction), cost);
      }
    }
  }

  async close(): Promise<void> {
    await this.inner.close();
  }
}

type Env = Record<string, string | undefined>;

function num(env: Env, k: string, def: number, min: number, max = Number.MAX_SAFE_INTEGER): number {
  const v = env[k];
  if (v === undefined || v === '') return def;
  const n = Number(v);
  if (!Number.isFinite(n) || n < min || n > max) configError(`${k} must be a number in [${min}, ${max}], got "${v}"`);
  return n;
}

/**
 * LIMITER_FAILURE_POLICY (open | closed | local; `defaultPolicy` when unset: ingest = local, the notifier's action
 * limiter = open), LIMITER_TIMEOUT_MS (5), LIMITER_BREAKER_FAILURES (5), LIMITER_BREAKER_PROBE_MS (1000),
 * LIMITER_BREAKER_ERROR_RATE (0.5; 0 = off), LIMITER_BREAKER_WINDOW_MS (10000), LIMITER_BREAKER_MIN_CALLS (20),
 * LIMITER_FAILCLOSED_RETRY_S (1), LIMITER_LOCAL_FRACTION (default 1 / LIMITER_EXPECTED_NODES, default 3 nodes).
 */
export function resilientConfigFromEnv(env: Env = process.env, defaultPolicy: FailurePolicy = 'local'): ResilientConfig {
  const policy = (env.LIMITER_FAILURE_POLICY || defaultPolicy) as FailurePolicy;
  if (!FAILURE_POLICIES.includes(policy)) configError(`LIMITER_FAILURE_POLICY must be open, closed or local, got "${policy}"`);
  const nodes = num(env, 'LIMITER_EXPECTED_NODES', 3, 1, 10_000);
  return {
    policy,
    timeoutMs: num(env, 'LIMITER_TIMEOUT_MS', 5, 1, 60_000),
    breakerFailures: num(env, 'LIMITER_BREAKER_FAILURES', 5, 0, 1_000_000),
    breakerProbeMs: num(env, 'LIMITER_BREAKER_PROBE_MS', 1_000, 1, 3_600_000),
    breakerErrorRate: num(env, 'LIMITER_BREAKER_ERROR_RATE', 0.5, 0, 1),
    breakerWindowMs: num(env, 'LIMITER_BREAKER_WINDOW_MS', 10_000, 100, 3_600_000),
    breakerMinCalls: num(env, 'LIMITER_BREAKER_MIN_CALLS', 20, 1, 1_000_000),
    failClosedRetryS: num(env, 'LIMITER_FAILCLOSED_RETRY_S', 1, 0, 3_600),
    localFraction: num(env, 'LIMITER_LOCAL_FRACTION', 1 / nodes, 0.0001, 1),
  };
}
