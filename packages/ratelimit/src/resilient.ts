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
import { CircuitBreaker } from '@eventpulse/retry';
import type { BreakerState } from '@eventpulse/retry';
import { LimitSpecError } from './params.js';
import { MemoryLimiter } from './limiters.js';
import type { LimiterMetrics } from './metrics.js';
import type { Clock, Decision, LimitSpec, LimiterKind, RateLimiter } from './types.js';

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
}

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
  readonly breaker: CircuitBreaker;
  private local: MemoryLimiter | null = null;
  private readonly clock: Clock;
  /** True from the first fallback until Redis answers again. */
  private degraded = false;

  constructor(
    readonly inner: RateLimiter,
    readonly o: ResilientOptions,
  ) {
    this.clock = o.clock ?? { now: () => Date.now() };
    const gauge = o.metrics?.breakerState.labels(o.name);
    gauge?.set(0);
    this.breaker = new CircuitBreaker(o.breakerFailures, o.breakerProbeMs, () => this.clock.now(), {
      errorRate: o.breakerErrorRate > 0 ? { threshold: o.breakerErrorRate, windowMs: o.breakerWindowMs, minCalls: o.breakerMinCalls } : undefined,
      onStateChange: (s) => gauge?.set(BREAKER_GAUGE[s]),
    });
  }

  get algorithm(): LimiterKind {
    return this.inner.algorithm;
  }

  get policy(): FailurePolicy {
    return this.o.policy;
  }

  /** Redis is being used (breaker closed, no fallback since the last success). */
  get healthy(): boolean {
    return !this.degraded && this.breaker.state() === 'closed';
  }

  async consume(key: string, spec: LimitSpec, cost = 1): Promise<Decision> {
    if (!this.breaker.tryAcquire()) return this.fallback(key, spec, cost, 'breaker_open');
    const t0 = performance.now();
    let d: Decision;
    try {
      d = await this.inner.consume(key, spec, cost);
    } catch (e) {
      if (e instanceof LimitSpecError) {
        this.breaker.onSuccess(); // Redis was not at fault; release a probe slot if this was one
        throw e;
      }
      this.breaker.onFailure();
      return this.fallback(key, spec, cost, fallbackReason(e));
    }
    this.o.metrics?.redisRtt.labels(this.o.name).observe((performance.now() - t0) / 1000);
    this.breaker.onSuccess();
    if (this.degraded) {
      this.degraded = false;
      this.local = null; // Redis is the truth again; the local counts were only a stand-in
    }
    return d;
  }

  private fallback(key: string, spec: LimitSpec, cost: number, reason: FallbackReason): Decision {
    this.degraded = true;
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
  if (!Number.isFinite(n) || n < min || n > max) throw new Error(`${k} must be a number in [${min}, ${max}], got "${v}"`);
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
  if (!FAILURE_POLICIES.includes(policy)) throw new Error(`LIMITER_FAILURE_POLICY must be open, closed or local, got "${policy}"`);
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
