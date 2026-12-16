import { Registry } from '@prometheus-io/client';
import { defineScenarios } from '../test/scenarios.js';
import { ExpiringMap, LimiterMetrics, LimitSpecError, MemoryLimiter, appClockOf, createLimiter, limiterClockFromEnv, limiterConfigFromEnv, limiterKey, tokenParams, windowParams } from './index.js';
import type { Algorithm, Clock } from './index.js';

/** In-memory backend: one limiter per algorithm, its clock set per call. */
const memo = new Map<Algorithm, { lim: MemoryLimiter; clock: { t: number } }>();
defineScenarios((algorithm) => {
  const clock = { t: 0 };
  const lim = new MemoryLimiter(algorithm, { clock: { now: () => clock.t } });
  memo.set(algorithm, { lim, clock });
  return async (key, spec, cost, now) => {
    clock.t = now;
    return lim.consume(key, spec, cost);
  };
});

describe('params', () => {
  it('rate in milli-tokens, window limit = floor(rate x window)', () => {
    expect(tokenParams({ ratePerS: 0.001, burst: 1 })).toEqual({ rateMilli: 1, burst: 1 });
    expect(tokenParams({ ratePerS: 12.3456, burst: 3 })).toEqual({ rateMilli: 12_346, burst: 3 });
    expect(windowParams({ ratePerS: 10, burst: 1, windowMs: 60_000 })).toEqual({ limit: 600, windowMs: 60_000 });
    expect(windowParams({ ratePerS: 0.5, burst: 1 })).toEqual({ limit: 1, windowMs: 1_000 }); // at least 1
  });

  it('rejects specs that would break integer math or make no sense', () => {
    expect(() => tokenParams({ ratePerS: 0, burst: 1 })).toThrow(LimitSpecError);
    expect(() => tokenParams({ ratePerS: 0.0001, burst: 1 })).toThrow(LimitSpecError);
    expect(() => tokenParams({ ratePerS: 10, burst: 1.5 })).toThrow(LimitSpecError);
    expect(() => tokenParams({ ratePerS: 10, burst: 100_000_001 })).toThrow(LimitSpecError);
    expect(() => windowParams({ ratePerS: 10, burst: 1, windowMs: 0 })).toThrow(LimitSpecError);
    const lim = new MemoryLimiter('token');
    expect(() => lim.consumeSync('t', { ratePerS: 1, burst: 1 }, 0)).toThrow(LimitSpecError);
    expect(() => lim.consumeSync('t', { ratePerS: 1, burst: 1 }, 1.5)).toThrow(LimitSpecError);
  });

  it('keys carry the tenant as a hash tag', () => {
    expect(limiterKey('token', 'acme')).toBe('rl:tb:{acme}');
    expect(limiterKey('sliding-log', 'acme')).toBe('rl:sl:{acme}');
    expect(() => limiterKey('token', 'a{b}')).toThrow(LimitSpecError);
  });
});

describe('factory, env, metrics', () => {
  it('LIMITER_ALGORITHM picks a drop-in implementation', () => {
    expect(limiterConfigFromEnv({})).toEqual({ algorithm: 'token' });
    expect(limiterConfigFromEnv({ LIMITER_ALGORITHM: 'sliding-log' })).toEqual({ algorithm: 'sliding-log' });
    expect(() => limiterConfigFromEnv({ LIMITER_ALGORITHM: 'leaky' })).toThrow(/LIMITER_ALGORITHM/);
    for (const a of ['token', 'fixed', 'sliding', 'sliding-log'] as const) expect(createLimiter(a, { backend: 'memory' }).algorithm).toBe(a);
  });

  it('LIMITER_CLOCK (R12): redis by default; app = this node\'s clock + LIMITER_CLOCK_SKEW_MS, refused in production', () => {
    expect(limiterClockFromEnv({})).toEqual({ clock: 'redis', skewMs: 0 });
    expect(appClockOf(limiterClockFromEnv({ LIMITER_CLOCK_SKEW_MS: '500' }))).toBeUndefined(); // skew ignored with redis
    const c = limiterClockFromEnv({ LIMITER_CLOCK: 'app', LIMITER_CLOCK_SKEW_MS: '-1500' });
    expect(c).toEqual({ clock: 'app', skewMs: -1500 });
    const now = Date.now();
    expect(Math.abs(appClockOf(c)!.now() - (now - 1500))).toBeLessThan(1000);
    expect(() => limiterClockFromEnv({ LIMITER_CLOCK: 'ntp' })).toThrow(/LIMITER_CLOCK/);
    expect(() => limiterClockFromEnv({ LIMITER_CLOCK: 'app', LIMITER_CLOCK_SKEW_MS: '1.5' })).toThrow(/SKEW/);
    expect(() => limiterClockFromEnv({ LIMITER_CLOCK: 'app', NODE_ENV: 'production' })).toThrow(/production/);
  });

  it('counts decisions by algorithm and outcome', async () => {
    const registry = new Registry();
    const metrics = new LimiterMetrics(registry);
    const clock: Clock = { now: () => 1_000 };
    const lim = createLimiter('token', { backend: 'memory', clock, metrics });
    await lim.consume('t', { ratePerS: 1, burst: 1 });
    await lim.consume('t', { ratePerS: 1, burst: 1 });
    await lim.consume('t', { ratePerS: 1, burst: 1 }, 2);
    const text = await registry.metrics();
    expect(text).toMatch(/ep_ratelimit_decisions_total\{algorithm="token",decision="allowed",source="local"\} 1/);
    expect(text).toMatch(/ep_ratelimit_decisions_total\{algorithm="token",decision="denied",source="local"\} 1/);
    expect(text).toMatch(/ep_ratelimit_decisions_total\{algorithm="token",decision="impossible",source="local"\} 1/);
  });
});

describe('memory bounds', () => {
  it('keys expire like PEXPIRE and the map never exceeds maxKeys', () => {
    const m = new ExpiringMap<number>(3, 2);
    m.set('a', 1, 100, 0);
    expect(m.get('a', 99)).toBe(1);
    expect(m.get('a', 100)).toBeUndefined();
    for (let i = 0; i < 10; i++) m.set(`k${i}`, i, 1_000, 0);
    expect(m.size).toBe(3);
    m.set('k9', 9, undefined, 0); // keep expiry
    expect(m.get('k9', 999)).toBe(9);
    expect(m.get('k9', 1_000)).toBeUndefined();
  });

  it('a flood of tenants is bounded by maxKeys', () => {
    let t = 0;
    const lim = new MemoryLimiter('token', { clock: { now: () => t }, maxKeys: 1_000 });
    for (let i = 0; i < 20_000; i++) {
      t += 1;
      lim.consumeSync(`tenant-${i}`, { ratePerS: 1, burst: 1 });
    }
    expect(lim.impl.store.size).toBeLessThanOrEqual(1_000);
  });
});
