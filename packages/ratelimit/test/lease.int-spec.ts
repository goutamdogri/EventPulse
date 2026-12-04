// lease.lua against the real main Redis (database 15): the in-memory twin as oracle (mixed with direct token-bucket
// calls on the same bucket), and three simulated nodes sharing one bucket in real time.
import { randomUUID } from 'node:crypto';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { LeaseLimiter, MemoryTokenBucket, RedisLeaseSource, RedisLimiter, limiterKey, tokenParams } from '../src/index.js';

const URL = process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15';
let redis: Redis;
const run = randomUUID().slice(0, 8);

beforeAll(async () => {
  redis = createRedis(redisConfigFromEnv({ REDIS_URL: URL, REDIS_COMMAND_TIMEOUT_MS: '2000' }), { profile: 'background', name: 'lease-test' });
  await redis.ping();
});
afterAll(async () => {
  const keys = await redis.keys(`rl:tb:{${run}*`);
  for (let i = 0; i < keys.length; i += 500) await redis.del(...keys.slice(i, i + 500));
  await closeRedis(redis);
});

const prng = (seed: number) => () => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};

it('lease.lua = its in-memory twin, interleaved with direct token-bucket calls on the same bucket (5000 sequences)', async () => {
  const lease = new RedisLeaseSource(redis, { test: true });
  const direct = new RedisLimiter('token', redis, { testClock: { now: () => 0 } });
  let next = 0;
  const bad: string[] = [];
  const worker = async () => {
    while (next < 5_000) {
      const seed = next++;
      const r = prng(seed + 7);
      const spec = { ratePerS: Math.ceil(r() * 20_000) / 1000, burst: 1 + Math.floor(r() * 30) };
      const p = tokenParams(spec);
      const tenant = `${run}-o${seed}`;
      const key = limiterKey('token', tenant);
      const twin = new MemoryTokenBucket();
      let t = 1_700_000_000_000 + Math.floor(r() * 10_000);
      for (let i = 0; i < 1 + Math.floor(r() * 10); i++) {
        t += Math.floor(r() * (r() < 0.5 ? 10 : 3_000));
        if (r() < 0.6) {
          const want = 1 + Math.floor(r() * p.burst);
          const need = 1 + Math.floor(r() * want);
          const m = twin.lease(key, p, want, need, t);
          const l = await lease.take(key, p, want, need, t);
          if (JSON.stringify(m) !== JSON.stringify([l.granted, l.remaining, l.retryMs, l.resetMs, l.refillMs])) bad.push(`seed ${seed} lease: ${JSON.stringify(m)} vs ${JSON.stringify(l)}`);
        } else {
          const cost = 1 + Math.floor(r() * 3);
          const m = twin.step(key, p, cost, t);
          const l = await direct.consumeAt(tenant, spec, cost, t);
          if (m[0] !== (l.allowed ? 1 : 0) || m[1] !== l.remaining || m[2] !== l.retryAfterMs) bad.push(`seed ${seed} direct: ${JSON.stringify(m)} vs ${JSON.stringify(l)}`);
        }
        if (bad.length) return;
      }
    }
  };
  await Promise.all(Array.from({ length: 100 }, worker));
  expect(bad.slice(0, 3)).toEqual([]);
});

it('lease.lua refuses want > burst or need > want', async () => {
  const src = new RedisLeaseSource(redis);
  await expect(src.take(`rl:tb:{${run}-bad}`, { rateMilli: 1000, burst: 5 }, 6, 1, 0)).rejects.toThrow(/need <= want <= burst/);
  await expect(src.take(`rl:tb:{${run}-bad}`, { rateMilli: 1000, burst: 5 }, 2, 3, 0)).rejects.toThrow(/need <= want <= burst/);
});

it('3 nodes x LEASE_SIZE 10 on one bucket (Redis TIME): allowed <= rate x T + burst + nodes x size, ~1 Redis call per 10 admitted', async () => {
  const NODES = 3;
  const SIZE = 10;
  const spec = { ratePerS: 500, burst: 100 };
  const nodes = Array.from({ length: NODES }, () => new LeaseLimiter({ source: new RedisLeaseSource(redis), size: SIZE, ttlMs: 1_000 }));
  const tenant = `${run}-nodes`;
  let allowed = 0;
  let requests = 0;
  const t0 = Date.now();
  const until = t0 + 2_000;
  await Promise.all(
    Array.from({ length: 30 }, async (_, c) => {
      const node = nodes[c % NODES];
      while (Date.now() < until) {
        requests++;
        if ((await node.consume(tenant, spec)).allowed) allowed++;
        if (requests % 50 === 0) await new Promise((r) => setImmediate(r));
      }
    }),
  );
  const elapsed = Date.now() - t0;
  const bound = spec.burst + Math.floor((spec.ratePerS * elapsed) / 1000) + NODES * SIZE;
  const calls = nodes.reduce((s, n) => s + n.stats.leaseCalls, 0);
  const granted = nodes.reduce((s, n) => s + n.stats.granted, 0);
  process.stderr.write(
    `[lease] ${NODES} nodes, ${requests} requests in ${elapsed} ms: ${allowed} allowed (bound ${bound}, ideal ~${spec.burst + Math.floor((spec.ratePerS * elapsed) / 1000)}), ${calls} Redis calls (${(requests / calls).toFixed(1)} requests per call), ${granted} granted\n`,
  );
  expect(allowed).toBeLessThanOrEqual(bound);
  expect(allowed).toBeLessThanOrEqual(granted); // never spends more than it leased
  expect(allowed).toBeGreaterThan((spec.ratePerS * elapsed) / 1000 * 0.8); // and does not starve
  expect(calls).toBeLessThan(requests / 5);
  expect(calls).toBeLessThanOrEqual(Math.ceil(granted / SIZE) + nodes.reduce((s, n) => s + n.stats.localDenials, 0) + 50);
});
