// RedisLimiter (one EVALSHA per consume, atomic, Redis TIME) and MemoryLimiter (the in-process twin). Same interface,
// same integer math, same decisions for the same inputs and time (the oracle test proves it).
// Stage 6 (step 5a): the Redis side is a RedisRouter. A plain client (SingleRedis) is the Stage 5 setup; a RingRedis
// sends each tenant to its ring node by the {tenant} hash tag, defines the scripts there on first use, and moves a
// moved tenant's keys from the previous owner before its first write (prepareWrite, strategy dual-read / drain).
import type { Redis } from 'ioredis';
import { asRouter, scriptOn } from '@eventpulse/redis';
import type { RedisRouter, ScriptDef } from '@eventpulse/redis';
import { scriptDef } from './lua.js';
import { MemoryFixedWindow, MemorySlidingLog, MemorySlidingWindow, MemoryTokenBucket } from './memory/algorithms.js';
import type { Raw } from './memory/algorithms.js';
import { decisionLabel } from './metrics.js';
import type { LimiterMetrics } from './metrics.js';
import { checkCost, limiterKey, tokenParams, windowParams } from './params.js';
import type { Algorithm, Clock, Decision, DecisionSource, LimitSpec, RateLimiter } from './types.js';

const systemClock: Clock = { now: () => Date.now() };

/** The integer parameters of one call: [a, b] = [rateMilli, burst] (token) or [limit, windowMs] (windows). */
function argsOf(algorithm: Algorithm, spec: LimitSpec): { a: number; b: number; limit: number } {
  if (algorithm === 'token') {
    const p = tokenParams(spec);
    return { a: p.rateMilli, b: p.burst, limit: p.burst };
  }
  const p = windowParams(spec);
  return { a: p.limit, b: p.windowMs, limit: p.limit };
}

function toDecision(raw: Raw | number[], limit: number, source: DecisionSource): Decision {
  return { allowed: raw[0] === 1, remaining: Number(raw[1]), retryAfterMs: Number(raw[2]), limit, resetMs: Number(raw[3]), source };
}

export interface RedisLimiterOptions {
  metrics?: LimiterMetrics;
  /**
   * TESTS ONLY: load the test variant of the script and send this clock's time as ARGV[4]. Without it the script
   * uses Redis TIME (production).
   */
  testClock?: Clock;
}

/**
 * Every key a tenant's state may be in right now, for the move to a new ring owner. The window algorithms append the
 * window index (from Redis TIME) to the prefix; the client's clock picks the neighbours, one window either side
 * covers any sane clock skew.
 */
export function stateKeys(algorithm: Algorithm, prefix: string, spec: LimitSpec, nowMs = Date.now()): string[] {
  if (algorithm === 'token') return [prefix];
  if (algorithm === 'sliding-log') return [prefix, `${prefix}:seq`];
  const { windowMs } = windowParams(spec);
  const idx = Math.floor(nowMs / windowMs);
  return [idx - 2, idx - 1, idx, idx + 1].map((i) => `${prefix}:${i}`);
}

export class RedisLimiter implements RateLimiter {
  private readonly router: RedisRouter;
  private readonly scriptName: string;
  private readonly def: ScriptDef;

  constructor(
    readonly algorithm: Algorithm,
    redis: Redis | RedisRouter,
    private readonly o: RedisLimiterOptions = {},
  ) {
    const variant = o.testClock ? 'test' : 'prod';
    this.scriptName = `rl_${algorithm.replace('-', '_')}${variant === 'test' ? '_test' : ''}`;
    this.def = scriptDef(algorithm, variant);
    this.router = asRouter(redis);
  }

  consume(key: string, spec: LimitSpec, cost = 1): Promise<Decision> {
    return this.call(key, spec, cost, this.o.testClock?.now());
  }

  /** TESTS ONLY (test variant): consume at an explicit time, so many sequences can share one client. */
  consumeAt(key: string, spec: LimitSpec, cost: number, nowMs: number): Promise<Decision> {
    if (!this.o.testClock) return Promise.reject(new Error('consumeAt needs the test variant (testClock)'));
    return this.call(key, spec, cost, nowMs);
  }

  private async call(key: string, spec: LimitSpec, cost: number, nowMs: number | undefined): Promise<Decision> {
    const { a, b, limit } = argsOf(this.algorithm, spec);
    checkCost(cost);
    const prefix = limiterKey(this.algorithm, key);
    const keys = this.algorithm === 'sliding-log' ? [prefix, `${prefix}:seq`] : [prefix];
    const args: (string | number)[] = [a, b, cost];
    if (nowMs !== undefined) args.push(nowMs);
    const m = this.o.metrics;
    const t0 = performance.now();
    let raw: number[];
    try {
      // the routing key is the tenant: the {tag} of every key above
      const moving = this.router.prepareWrite(key, () => stateKeys(this.algorithm, prefix, spec, nowMs));
      if (moving) await moving;
      raw = (await scriptOn(this.router.clientFor(key), this.scriptName, this.def)(keys, args)) as number[];
    } catch (e) {
      m?.redisCalls.labels(this.algorithm, 'error').inc();
      throw e;
    }
    m?.scriptSeconds.labels(this.algorithm).observe((performance.now() - t0) / 1000);
    m?.redisCalls.labels(this.algorithm, 'ok').inc();
    const d = toDecision(raw, limit, 'redis');
    m?.decisions.labels(this.algorithm, decisionLabel(d.allowed, d.retryAfterMs), 'redis').inc();
    return d;
  }

  /** The client belongs to the caller (shared by several limiters / the idempotency store). */
  async close(): Promise<void> {}
}

export interface MemoryLimiterOptions {
  clock?: Clock;
  /** Keys kept at most (a flood of tenants cannot grow memory without bound); default 100 000. */
  maxKeys?: number;
  metrics?: LimiterMetrics;
  /** Decision.source; 'local' for the step-6 fallback. */
  source?: DecisionSource;
}

export class MemoryLimiter implements RateLimiter {
  readonly impl: MemoryTokenBucket | MemoryFixedWindow | MemorySlidingWindow | MemorySlidingLog;
  private readonly clock: Clock;

  constructor(
    readonly algorithm: Algorithm,
    private readonly o: MemoryLimiterOptions = {},
  ) {
    this.clock = o.clock ?? systemClock;
    this.impl =
      algorithm === 'token'
        ? new MemoryTokenBucket(o.maxKeys)
        : algorithm === 'fixed'
          ? new MemoryFixedWindow(o.maxKeys)
          : algorithm === 'sliding'
            ? new MemorySlidingWindow(o.maxKeys)
            : new MemorySlidingLog(o.maxKeys);
  }

  /** Synchronous core (property tests, the lease limiter of step 3b). */
  consumeSync(key: string, spec: LimitSpec, cost = 1): Decision {
    checkCost(cost);
    const prefix = limiterKey(this.algorithm, key);
    const now = this.clock.now();
    let raw: Raw;
    let limit: number;
    if (this.algorithm === 'token') {
      const p = tokenParams(spec);
      raw = (this.impl as MemoryTokenBucket).step(prefix, p, cost, now);
      limit = p.burst;
    } else {
      const p = windowParams(spec);
      raw = (this.impl as MemoryFixedWindow).step(prefix, p, cost, now);
      limit = p.limit;
    }
    const d = toDecision(raw, limit, this.o.source ?? 'local');
    this.o.metrics?.decisions.labels(this.algorithm, decisionLabel(d.allowed, d.retryAfterMs), d.source).inc();
    return d;
  }

  async consume(key: string, spec: LimitSpec, cost = 1): Promise<Decision> {
    return this.consumeSync(key, spec, cost);
  }

  async close(): Promise<void> {
    this.impl.store.clear();
  }
}
