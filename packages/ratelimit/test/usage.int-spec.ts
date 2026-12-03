// Usage counters against the real main Redis (database 15): write through the recorder, read back by range, TTL.
import { randomUUID } from 'node:crypto';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { USAGE_TTL_S, UsageRecorder, readUsage, usageKey, usageRange } from '../src/index.js';

const URL = process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15';
let redis: Redis;
const tenant = `usage_${randomUUID().slice(0, 8)}`;

beforeAll(async () => {
  redis = createRedis(redisConfigFromEnv({ REDIS_URL: URL, REDIS_COMMAND_TIMEOUT_MS: '2000' }), { profile: 'background', name: 'usage-test' });
  await redis.ping();
});
afterAll(async () => {
  const keys = await redis.keys(`usage:{${tenant}}:*`);
  if (keys.length) await redis.del(...keys);
  await closeRedis(redis);
});

it('records over two days, flushes on a timer, reads back per day with totals; keys expire after 35 days', async () => {
  let now = Date.parse('2026-12-02T23:59:59Z');
  const r = new UsageRecorder(redis, { clock: () => now, flushMs: 20 }).start();
  for (let i = 0; i < 1_000; i++) r.record(tenant, 'allowed');
  r.record(tenant, 'denied', 7);
  now = Date.parse('2026-12-03T00:00:01Z');
  r.record(tenant, 'allowed', 3);
  r.record(tenant, 'payload');
  await new Promise((res) => setTimeout(res, 100));
  await r.stop();
  expect(r.stats).toMatchObject({ written: 1_011, dropped: 0, flushErrors: 0 });

  const rep = await readUsage(redis, tenant, usageRange('2026-12-01', '2026-12-03'));
  expect(rep.days).toEqual([
    { date: '2026-12-01', allowed: 0, denied: 0, payload: 0 },
    { date: '2026-12-02', allowed: 1_000, denied: 7, payload: 0 },
    { date: '2026-12-03', allowed: 3, denied: 0, payload: 1 },
  ]);
  expect(rep.totals).toEqual({ allowed: 1_003, denied: 7, payload: 1 });
  const ttl = await redis.ttl(usageKey(tenant, '20261203'));
  expect(ttl).toBeGreaterThan(USAGE_TTL_S - 10);
  expect(ttl).toBeLessThanOrEqual(USAGE_TTL_S);
});
