import { Registry } from '@prometheus-io/client';
import { LimitSpecError } from './params.js';
import { LimiterMetrics } from './metrics.js';
import { MemoryLimiter } from './limiters.js';
import { LimiterUnavailableError, ResilientLimiter, fallbackReason, localSpec, resilientConfigFromEnv } from './resilient.js';
import type { FailurePolicy, ResilientConfig } from './resilient.js';
import type { Decision, LimitSpec, RateLimiter } from './types.js';

/** A "Redis" limiter (really the memory twin) that can be made to time out or refuse. */
class FlakyRedis implements RateLimiter {
  readonly algorithm = 'token' as const;
  mode: 'ok' | 'timeout' | 'refuse' = 'ok';
  calls = 0;
  constructor(private readonly twin: MemoryLimiter) {}
  async consume(key: string, spec: LimitSpec, cost = 1): Promise<Decision> {
    this.calls++;
    if (this.mode === 'timeout') throw new Error('Command timed out');
    if (this.mode === 'refuse') throw new Error("Stream isn't writeable and enableOfflineQueue options is false");
    return { ...this.twin.consumeSync(key, spec, cost), source: 'redis' };
  }
  async close() {}
}

const SPEC: LimitSpec = { ratePerS: 30, burst: 30 };

function setup(policy: FailurePolicy, over: Partial<ResilientConfig> = {}) {
  const clock = { t: 1_000_000, now() { return this.t; } };
  const redis = new FlakyRedis(new MemoryLimiter('token', { clock }));
  const registry = new Registry();
  const metrics = new LimiterMetrics(registry);
  const cfg: ResilientConfig = { ...resilientConfigFromEnv({}, policy), ...over };
  const lim = new ResilientLimiter(redis, { ...cfg, name: 'ingest', metrics, clock });
  return { lim, redis, clock, registry };
}

const allowedOf = async (lim: RateLimiter, n: number, key = 't') => {
  let a = 0;
  for (let i = 0; i < n; i++) if ((await lim.consume(key, SPEC)).allowed) a++;
  return a;
};

describe('ResilientLimiter (S5-F4)', () => {
  it('Redis healthy: decisions come from Redis, nothing falls back', async () => {
    const { lim, registry } = setup('local');
    const d = await lim.consume('t', SPEC);
    expect(d.source).toBe('redis');
    expect(lim.healthy).toBe(true);
    expect(await registry.metrics()).not.toMatch(/ep_ratelimit_fallback_total\{/);
  });

  it('[G21.open] open: every request is allowed (source failopen, remaining unknown), counted by reason', async () => {
    const { lim, redis, registry } = setup('open');
    redis.mode = 'timeout';
    const d = await lim.consume('t', SPEC);
    expect(d).toMatchObject({ allowed: true, source: 'failopen', remaining: -1 });
    expect(await allowedOf(lim, 100)).toBe(100);
    const text = await registry.metrics();
    expect(text).toMatch(/ep_ratelimit_fallback_total\{policy="open",reason="timeout"\} 5/); // then the breaker opened
    expect(text).toMatch(/ep_ratelimit_fallback_total\{policy="open",reason="breaker_open"\} 96/);
    expect(text).toMatch(/ep_ratelimit_decisions_total\{algorithm="token",decision="allowed",source="failopen"\} 101/);
  });

  it('[G21.closed] closed: LimiterUnavailableError (503) with the configured Retry-After; reason conn when refused', async () => {
    const { lim, redis } = setup('closed', { failClosedRetryS: 2 });
    redis.mode = 'refuse';
    const e = await lim.consume('t', SPEC).catch((x) => x);
    expect(e).toBeInstanceOf(LimiterUnavailableError);
    expect(e).toMatchObject({ reason: 'conn', retryAfterS: 2 });
    expect(lim.healthy).toBe(false);
  });

  it('[G21.local] local: each node enforces its fraction of the limit (1/3 by default) while Redis is down', async () => {
    const { lim, redis, clock } = setup('local');
    redis.mode = 'refuse';
    expect(await allowedOf(lim, 50)).toBe(10); // burst 30 / 3
    clock.t += 1_000;
    expect(await allowedOf(lim, 50)).toBe(10); // rate 30 / 3 per second
    expect((await lim.consume('other', SPEC)).source).toBe('local'); // per tenant
    expect(await allowedOf(lim, 50, 'other')).toBe(9);
  });

  it('[G21.breaker] breaker: 5 consecutive failures open it; while open Redis is not called; a probe per second; recovery closes it and drops the local state', async () => {
    const { lim, redis, clock, registry } = setup('local');
    redis.mode = 'timeout';
    for (let i = 0; i < 20; i++) await lim.consume('t', SPEC);
    expect(redis.calls).toBe(5);
    expect(lim.breaker.state()).toBe('open');
    expect(await registry.metrics()).toMatch(/ep_ratelimit_breaker_state\{limiter="ingest"\} 2/);

    clock.t += 1_000; // half-open: one probe, which fails
    await lim.consume('t', SPEC);
    await lim.consume('t', SPEC);
    expect(redis.calls).toBe(6);
    expect(lim.breaker.state()).toBe('open');

    redis.mode = 'ok';
    clock.t += 1_000;
    const d = await lim.consume('t', SPEC); // the probe succeeds
    expect(d.source).toBe('redis');
    expect(lim.breaker.state()).toBe('closed');
    expect(lim.healthy).toBe(true);
    expect(await registry.metrics()).toMatch(/ep_ratelimit_breaker_state\{limiter="ingest"\} 0/);

    // Local state was dropped: a new outage starts from a full local bucket.
    redis.mode = 'refuse';
    expect(await allowedOf(lim, 50)).toBe(10);
  });

  it('breaker: > 50 % errors in 10 s (with >= 20 calls) opens it even without 5 in a row', async () => {
    const { lim, redis } = setup('open');
    for (let i = 0; i < 30; i++) {
      redis.mode = i % 3 === 0 ? 'ok' : 'timeout'; // 2 of 3 fail, never 5 in a row
      await lim.consume(`k${i}`, SPEC);
    }
    expect(lim.breaker.state()).toBe('open');
  });

  it('a bad spec is the caller bug: rethrown, no fallback, the breaker stays closed', async () => {
    const { lim } = setup('open');
    for (let i = 0; i < 10; i++) await expect(lim.consume('t', SPEC, 0)).rejects.toBeInstanceOf(LimitSpecError);
    expect(lim.breaker.state()).toBe('closed');
  });

  it('local fraction math and error classification', () => {
    expect(localSpec({ ratePerS: 100, burst: 200 }, 1 / 3)).toEqual({ ratePerS: 33.333, burst: 66 });
    expect(localSpec({ ratePerS: 0.002, burst: 1 }, 0.25)).toEqual({ ratePerS: 0.001, burst: 1 }); // floors
    expect(fallbackReason(new Error('Command timed out'))).toBe('timeout');
    expect(fallbackReason(new Error('Connection is closed.'))).toBe('conn');
  });

  it('config from env: defaults, fraction from expected nodes, validation', () => {
    const d = resilientConfigFromEnv({});
    expect(d).toMatchObject({ policy: 'local', timeoutMs: 5, breakerFailures: 5, breakerProbeMs: 1_000, failClosedRetryS: 1 });
    expect(d.localFraction).toBeCloseTo(1 / 3);
    expect(resilientConfigFromEnv({}, 'open').policy).toBe('open');
    expect(resilientConfigFromEnv({ LIMITER_EXPECTED_NODES: '4' }).localFraction).toBe(0.25);
    expect(resilientConfigFromEnv({ LIMITER_LOCAL_FRACTION: '0.5', LIMITER_EXPECTED_NODES: '4' }).localFraction).toBe(0.5);
    expect(() => resilientConfigFromEnv({ LIMITER_FAILURE_POLICY: 'maybe' })).toThrow();
    expect(() => resilientConfigFromEnv({ LIMITER_TIMEOUT_MS: '0' })).toThrow();
  });

  it('[S6-F5] partitioned by ring node: a dead node sends only its tenants to the policy, the others stay exact', async () => {
    const clock = { t: 1_000_000, now() { return this.t; } };
    const twin = new MemoryLimiter('token', { clock });
    const dead = new Set<string>();
    const nodeOf = (k: string) => (k.startsWith('x') ? 'node-x' : 'node-y');
    const inner: RateLimiter = {
      algorithm: 'token',
      async consume(key, spec, cost = 1) {
        if (dead.has(nodeOf(key))) throw new Error('connect ECONNREFUSED');
        return { ...twin.consumeSync(key, spec, cost), source: 'redis' };
      },
      async close() {},
    };
    const registry = new Registry();
    const metrics = new LimiterMetrics(registry);
    const lim = new ResilientLimiter(inner, { ...resilientConfigFromEnv({}, 'open'), name: 'ingest', metrics, clock, partitionOf: nodeOf });
    dead.add('node-x');
    for (let i = 0; i < 10; i++) await lim.consume('x1', SPEC);
    expect(lim.breakerStates()).toMatchObject({ 'node-x': 'open' });
    expect(lim.breakerState()).toBe('open');
    expect(await registry.metrics()).toMatch(/ep_ratelimit_breaker_state\{limiter="ingest"\} 2/);
    // tenants on node-y: exact decisions from "Redis", their breaker closed
    expect(await allowedOf(lim, 50, 'y1')).toBe(30);
    expect((await lim.consume('y1', SPEC)).source).toBe('redis');
    expect(lim.breakerStates()['node-y']).toBe('closed');
    // node-x back: after the probe interval its breaker closes again
    dead.clear();
    clock.t += 2_000;
    expect((await lim.consume('x1', SPEC)).source).toBe('redis');
    expect(lim.breakerState()).toBe('closed');
    expect(lim.healthy).toBe(true);
  });
});
