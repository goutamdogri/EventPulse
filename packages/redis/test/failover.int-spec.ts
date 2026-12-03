// Integration: the clients packages/redis builds, against the running "ep-main" Sentinel group and redis-cache
// (make infra-up). These tests FORCE Sentinel failovers of the dev group; afterAll always fails back so "redis"
// (ep-redis, :6379) is the primary again for services that use REDIS_MODE=standalone. Database 15 only.

import { Redis } from 'ioredis';
import { Registry } from '@prometheus-io/client';
import { RedisMetrics, closeRedis, connectedNode, createRedis, defineScripts, redisConfigFromEnv } from '../src/index.js';

const GROUP = 'ep-main';
const sentinel = new Redis({ host: 'localhost', port: 26379, lazyConnect: true });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function primaryHost(): Promise<string> {
  const r = (await sentinel.call('SENTINEL', 'get-master-addr-by-name', GROUP)) as string[];
  return r[0];
}

async function until<T>(what: string, fn: () => Promise<T>, timeoutMs = 30_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown;
  while (Date.now() < deadline) {
    try {
      return await fn();
    } catch (e) {
      last = e;
      await sleep(100);
    }
  }
  throw new Error(`${what} not reached in ${timeoutMs} ms: ${last instanceof Error ? last.message : String(last)}`);
}

/** SENTINEL FAILOVER, retried while Sentinel refuses (NOGOODSLAVE: the demoted node is still resyncing; INPROG). */
async function failover(): Promise<{ from: string; to: string; ms: number }> {
  const from = await primaryHost();
  const start = Date.now();
  await until('failover accepted', async () => sentinel.call('SENTINEL', 'FAILOVER', GROUP));
  const to = await until('new primary', async () => {
    const now = await primaryHost();
    if (now === from) throw new Error(`primary still ${now}`);
    return now;
  });
  return { from, to, ms: Date.now() - start };
}

const sentinelCfg = () => redisConfigFromEnv({ REDIS_MODE: 'sentinel', REDIS_DB: '15', REDIS_COMMAND_TIMEOUT_MS: '200', REDIS_CONNECT_TIMEOUT_MS: '500' });

beforeAll(async () => {
  await sentinel.connect();
  // Start from the documented topology, whatever an interrupted earlier run left behind.
  if ((await primaryHost()) !== 'redis') await failover();
});

afterAll(async () => {
  try {
    if ((await primaryHost()) !== 'redis') await failover();
    expect(await primaryHost()).toBe('redis');
  } finally {
    sentinel.disconnect();
  }
});

describe('sentinel mode', () => {
  it('finds the primary through Sentinel and maps it with natMap', async () => {
    const c = createRedis(sentinelCfg(), { profile: 'hot', name: 'int-connect' });
    try {
      await until('ready', async () => c.ping());
      expect(((await c.call('ROLE')) as unknown[])[0]).toBe('master');
      expect(connectedNode(c)).toMatch(/:6379$/); // "redis:6379" -> localhost:6379
    } finally {
      await closeRedis(c);
    }
  });

  it('follows a failover: writes go to the new primary, scripts survive NOSCRIPT, the change is counted', async () => {
    const registry = new Registry();
    const metrics = new RedisMetrics(registry);
    const changes: string[] = [];
    const c = createRedis(sentinelCfg(), { profile: 'hot', name: 'int-failover', metrics, onNodeChange: (f, t) => changes.push(`${f}->${t}`) });
    const s = defineScripts(c, { bump: { lua: "return redis.call('INCRBY', KEYS[1], ARGV[1])", numberOfKeys: 1 } });
    try {
      await until('ready', async () => c.ping());
      await c.del('it:redis:counter');
      expect(await s.bump(['it:redis:counter'], [5])).toBe(5);
      // Replication is async: a write the replica has not received yet is LOST on promotion (seen while building
      // this test, when the replica was still full-resyncing after the previous failback). WAIT until one replica
      // acknowledged it, so this test checks failover handling, not that loss (R3 measures the loss).
      await until('write replicated', async () => {
        const acked = (await c.call('WAIT', '1', '1000')) as number;
        if (acked < 1) throw new Error('no replica acknowledged the write yet');
      });

      const f = await failover();
      expect(f).toMatchObject({ from: 'redis', to: 'redis-replica' });
      console.log(`failover redis -> redis-replica observed by Sentinel in ${f.ms} ms`);

      // Sentinel announces the new primary BEFORE the old one is demoted: for a moment the old node still answers
      // as master and accepts writes, and those writes are lost when it resyncs as a replica (seen while building
      // this test; R3 measures it). So wait until the client has really moved (+switch-master -> reconnect), and
      // only then write. Hot profile: commands fail fast while it reconnects.
      const t0 = Date.now();
      await until(
        'client on the new primary',
        async () => {
          await c.ping();
          if (!connectedNode(c)?.endsWith(':6380')) throw new Error(`still on ${connectedNode(c)}`);
        },
        30_000,
      );
      const v = await until('write on the new primary', async () => s.bump(['it:redis:counter'], [1]), 30_000);
      console.log(`client on the new primary and writing ${Date.now() - t0} ms after the switch was visible`);
      expect(((await c.call('ROLE')) as unknown[])[0]).toBe('master');
      expect(connectedNode(c)).toMatch(/:6380$/); // "redis-replica:6379" -> localhost:6380
      // The replica had the key (async replication, nothing was written in between): 5 + 1.
      expect(v).toBe(6);

      // The script cache is per node and not replicated: flush it, EVALSHA gets NOSCRIPT, ioredis falls back to EVAL.
      await c.script('FLUSH');
      expect(await s.bump(['it:redis:counter'], [1])).toBe(7);

      expect(changes).toHaveLength(1);
      expect(await registry.metrics()).toMatch(/ep_redis_role_changes_total\{client="int-failover"\} 1/);
    } finally {
      await c.del('it:redis:counter').catch(() => undefined);
      await closeRedis(c);
    }
  });

  it('a client created after a failover connects to the current primary directly', async () => {
    if ((await primaryHost()) === 'redis') await failover();
    const c = createRedis(sentinelCfg(), { profile: 'hot', name: 'int-late' });
    try {
      await until('ready', async () => c.ping());
      expect(connectedNode(c)).toMatch(/:6380$/);
      expect(((await c.call('ROLE')) as unknown[])[0]).toBe('master');
    } finally {
      await closeRedis(c);
    }
  });
});

describe('hot profile', () => {
  it('fails fast when Redis is unreachable: no offline queue, no retries', async () => {
    const c = createRedis(redisConfigFromEnv({ REDIS_URL: 'redis://localhost:6399/15', REDIS_CONNECT_TIMEOUT_MS: '200' }), { profile: 'hot', name: 'int-dead' });
    try {
      const t0 = Date.now();
      await expect(c.get('x')).rejects.toThrow();
      expect(Date.now() - t0).toBeLessThan(100);
    } finally {
      c.disconnect();
    }
  });
});

describe('redis-cache', () => {
  it('is a separate allkeys-lru node on :6390', async () => {
    const c = createRedis(redisConfigFromEnv({}, 'REDIS_CACHE', { url: 'redis://localhost:6390/15' }), { profile: 'hot', name: 'int-cache' });
    try {
      await until('ready', async () => c.ping());
      expect(await c.config('GET', 'maxmemory-policy')).toEqual(['maxmemory-policy', 'allkeys-lru']);
      expect(((await c.call('ROLE')) as unknown[])[0]).toBe('master');
    } finally {
      await closeRedis(c);
    }
  });
});
