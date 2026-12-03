// RedisLimiter (one EVALSHA per consume, atomic, Redis TIME) and MemoryLimiter (the in-process twin). Same interface,
// same integer math, same decisions for the same inputs and time (the oracle test proves it).
import type { Redis } from 'ioredis';
import { defineScripts } from '@eventpulse/redis';
import type { ScriptFn } from '@eventpulse/redis';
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

export class RedisLimiter implements RateLimiter {
  private readonly script: ScriptFn;

  constructor(
    readonly algorithm: Algorithm,
    private readonly redis: Redis,
    private readonly o: RedisLimiterOptions = {},
  ) {
    const variant = o.testClock ? 'test' : 'prod';
    const name = `rl_${algorithm.replace('-', '_')}${variant === 'test' ? '_test' : ''}`;
    this.script = defineScripts(redis, { [name]: scriptDef(algorithm, variant) })[name];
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
      raw = (await this.script(keys, args)) as number[];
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
