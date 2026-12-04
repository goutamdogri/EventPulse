// Bench smoke (plan 3b.4): every limiter runs briefly against Redis database 15 and the report is valid JSON with
// every measurement present; no key is left behind.
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import { bench, table } from './run.ts';

const URL = process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15';

it('all five limiters, 1 s each: a valid report', async () => {
  const redis = createRedis(redisConfigFromEnv({ REDIS_URL: URL, REDIS_COMMAND_TIMEOUT_MS: '2000' }), { profile: 'background', name: 'limiter-bench-smoke' });
  try {
    const runId = `lbsmoke${Date.now()}`;
    const report = await bench(redis, { algorithms: ['token', 'fixed', 'sliding', 'sliding-log', 'lease'], pattern: 'bursty', tenants: 5, durationMs: 1_000, concurrency: 16, ratePerS: 20, burst: 20, factor: 2, seed: 1, nodes: 3, leaseSize: 5, leaseTtlMs: 1_000, runId }, 'localhost:6379/15');
    const parsed = JSON.parse(JSON.stringify(report));
    expect(parsed.results.map((r: { algorithm: string }) => r.algorithm)).toEqual(['token', 'fixed', 'sliding', 'sliding-log', 'lease']);
    for (const r of parsed.results) {
      expect(r.requests).toBeGreaterThan(0);
      expect(r.accuracy.admitted).toBeGreaterThan(0);
      expect(r.redis.commandsPerRequest).toBeGreaterThan(0);
      expect(r.memory.bytesPerTenant).toBeGreaterThan(0);
      expect(r.latencyMs.p99).toBeGreaterThanOrEqual(r.latencyMs.p50);
    }
    const byAlg = Object.fromEntries(parsed.results.map((r: { algorithm: string }) => [r.algorithm, r]));
    expect(byAlg.token.redis.scriptsPerRequest).toBeGreaterThanOrEqual(0.9); // one script per request (others may share the server)
    expect(byAlg.lease.redis.scriptsPerRequest).toBeLessThan(byAlg.token.redis.scriptsPerRequest);
    expect(byAlg['sliding-log'].memory.bytesPerTenant).toBeGreaterThan(byAlg.token.memory.bytesPerTenant);
    expect(table(report).split('\n')).toHaveLength(7);
    expect(await redis.keys(`rl:*{${runId}*`)).toEqual([]);
  } finally {
    await closeRedis(redis);
  }
});
