// The Lua scripts against the real main Redis (database 15): scenarios, the in-memory oracle, concurrency, expiry.
import { randomUUID } from 'node:crypto';
import { Registry } from '@prometheus-io/client';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { ALGORITHMS, LimiterMetrics, MemoryLimiter, RedisLimiter, limiterKey, scriptDef } from '../src/index.js';
import type { Algorithm, Decision, LimitSpec } from '../src/index.js';
import { T0, defineScenarios } from './scenarios.js';

const URL = process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15';
let redis: Redis;
const run = randomUUID().slice(0, 8);

beforeAll(async () => {
  redis = createRedis(redisConfigFromEnv({ REDIS_URL: URL, REDIS_COMMAND_TIMEOUT_MS: '2000' }), { profile: 'background', name: 'ratelimit-test' });
  await redis.ping();
  expect(URL).toMatch(/\/(1[0-5]|[1-9])$/); // never database 0
});
afterAll(async () => {
  const keys = await redis.keys(`rl:*`);
  for (let i = 0; i < keys.length; i += 500) await redis.del(...keys.slice(i, i + 500));
  await closeRedis(redis);
});

const testLimiters = new Map<Algorithm, RedisLimiter>();
const testLimiter = (a: Algorithm) => {
  let l = testLimiters.get(a);
  if (!l) testLimiters.set(a, (l = new RedisLimiter(a, redis, { testClock: { now: () => 0 } })));
  return l;
};

describe('Lua scripts (test variant, explicit time): the shared scenarios', () => {
  defineScenarios((algorithm) => (key, spec, cost, now) => testLimiter(algorithm).consumeAt(`${run}-${key}`, spec, cost, now));
});

describe('Lua vs the in-memory oracle', () => {
  /** Deterministic PRNG (mulberry32), so a failure is reproducible from its seed. */
  const prng = (seed: number) => () => {
    seed |= 0;
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };

  it.each(ALGORITHMS)('%s: 10 000 random (time, cost) sequences give identical decisions', async (algorithm) => {
    const lua = testLimiter(algorithm);
    const SEQS = 10_000;
    const CONCURRENCY = 200;
    let next = 0;
    let steps = 0;
    const mismatches: string[] = [];
    const worker = async () => {
      while (next < SEQS) {
        const seed = next++;
        const r = prng(seed + 1);
        const spec: LimitSpec = { ratePerS: Math.ceil(r() * 50_000) / 1000, burst: 1 + Math.floor(r() * 20), windowMs: 10 + Math.floor(r() * 2_000) };
        let t = T0 + Math.floor(r() * 10_000);
        const clock = { t };
        const mem = new MemoryLimiter(algorithm, { clock: { now: () => clock.t } });
        const key = `${run}-o${seed}`;
        const len = 1 + Math.floor(r() * 12);
        for (let i = 0; i < len; i++) {
          t += r() < 0.5 ? Math.floor(r() * 5) : Math.floor(r() * 3_000);
          clock.t = t;
          const cost = r() < 0.05 ? 25 : 1 + Math.floor(r() * 5);
          const m: Decision = mem.consumeSync(key, spec, cost);
          const l: Decision = await lua.consumeAt(key, spec, cost, t);
          steps++;
          if (m.allowed !== l.allowed || m.remaining !== l.remaining || m.retryAfterMs !== l.retryAfterMs || m.resetMs !== l.resetMs) {
            mismatches.push(`seed ${seed} step ${i}: memory ${JSON.stringify(m)} lua ${JSON.stringify(l)}`);
            break;
          }
        }
      }
    };
    await Promise.all(Array.from({ length: CONCURRENCY }, worker));
    expect(mismatches.slice(0, 5)).toEqual([]);
    expect(steps).toBeGreaterThan(SEQS);
  });
});

describe('production variant (Redis TIME)', () => {
  it('100 parallel clients x 50 requests on one bucket: allowed <= burst + rate x elapsed, tokens never negative', async () => {
    const registry = new Registry();
    const lim = new RedisLimiter('token', redis, { metrics: new LimiterMetrics(registry) });
    const key = `${run}-conc`;
    const spec = { ratePerS: 200, burst: 100 };
    let allowed = 0;
    let minRemaining = Infinity;
    const t0 = Date.now();
    await Promise.all(
      Array.from({ length: 100 }, async () => {
        for (let i = 0; i < 50; i++) {
          const d = await lim.consume(key, spec);
          if (d.allowed) allowed++;
          minRemaining = Math.min(minRemaining, d.remaining);
        }
      }),
    );
    const elapsed = Date.now() - t0; // >= the span of Redis TIME between the first and the last script
    const bound = spec.burst + Math.floor((spec.ratePerS * elapsed) / 1000);
    const tokens = Number(await redis.hget(limiterKey('token', key), 't'));
    process.stderr.write(`[ratelimit] concurrency: ${allowed} allowed of 5000 in ${elapsed} ms (bound ${bound}), tokens after ${tokens / 1e6}\n`);
    expect(allowed).toBeGreaterThanOrEqual(spec.burst);
    expect(allowed).toBeLessThanOrEqual(bound);
    expect(minRemaining).toBeGreaterThanOrEqual(0);
    expect(tokens).toBeGreaterThanOrEqual(0);
    expect(await registry.metrics()).toMatch(/ep_ratelimit_redis_calls_total\{algorithm="token",outcome="ok"\} 5000/);
  });

  it('keys expire: token bucket after 2 x fill time, windows after 2 windows', async () => {
    const tb = new RedisLimiter('token', redis);
    const fw = new RedisLimiter('fixed', redis);
    const sl = new RedisLimiter('sliding-log', redis);
    const key = `${run}-exp`;
    await tb.consume(key, { ratePerS: 10, burst: 5 }); // fill 500 ms -> PEXPIRE 1000
    await fw.consume(key, { ratePerS: 10, burst: 1, windowMs: 300 });
    await sl.consume(key, { ratePerS: 10, burst: 1, windowMs: 300 });
    const pttl = await redis.pttl(limiterKey('token', key));
    expect(pttl).toBeGreaterThan(900);
    expect(pttl).toBeLessThanOrEqual(1_000);
    const fwKeys = await redis.keys(`${limiterKey('fixed', key).replace(/[{}]/g, '\\$&')}:*`);
    expect(fwKeys).toHaveLength(1);
    expect(await redis.pttl(fwKeys[0])).toBeLessThanOrEqual(600);
    await new Promise((r) => setTimeout(r, 1_100));
    expect(await redis.exists(limiterKey('token', key), fwKeys[0], limiterKey('sliding-log', key), `${limiterKey('sliding-log', key)}:seq`)).toBe(0);
  });

  it('the production variant ignores a time argument', async () => {
    const lim = new RedisLimiter('token', redis);
    await expect(lim.consumeAt('x', { ratePerS: 1, burst: 1 }, 1, 0)).rejects.toThrow(/test variant/);
    const r = redis as unknown as Record<string, (...a: unknown[]) => Promise<number[]>>;
    const key = limiterKey('token', `${run}-time`);
    await r.ep_rl_token(key, 1000, 1, 1, '5'); // ARGV[4] = 5 ms after the epoch: must be ignored
    expect(Math.abs(Number(await redis.hget(key, 'ts')) - Date.now())).toBeLessThan(5_000);
  });

  it('bad arguments are refused by the script itself', async () => {
    redis.defineCommand('ep_rl_raw_tb', { lua: scriptDef('token').lua, numberOfKeys: 1 });
    const r = redis as unknown as Record<string, (...a: unknown[]) => Promise<unknown>>;
    await expect(r.ep_rl_raw_tb(`rl:tb:{${run}-bad}`, 0, 1, 1)).rejects.toThrow(/must be >= 1/);
  });
});
