// Integration: CacheAside against the real redis-cache (allkeys-lru, :6390) and its Toxiproxy proxy
// (:16390 -> redis-cache:6390, `make toxiproxy`). Every test uses its own cache name, so keys never collide.
import { randomUUID } from 'node:crypto';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { CacheAside, redisL2 } from '../src/index.js';
import type { CacheAsideOptions, Loaded } from '../src/index.js';

const TOXI = process.env.TOXI_URL ?? 'http://localhost:8474';
const DIRECT = 'redis://localhost:6390';
const VIA_PROXY = 'redis://localhost:16390';
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const setProxy = async (enabled: boolean) => {
  const r = await fetch(`${TOXI}/proxies/redis-cache`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ enabled }) });
  if (!r.ok) throw new Error(`toxiproxy proxy "redis-cache": ${r.status} (run \`make toxiproxy\`)`);
};

const clients: Redis[] = [];
function client(url = DIRECT): Redis {
  const c = createRedis(redisConfigFromEnv({ REDIS_URL: url, REDIS_COMMAND_TIMEOUT_MS: '100', REDIS_CONNECT_TIMEOUT_MS: '300' }), { profile: 'hot', name: 'cache-test' });
  clients.push(c);
  return c;
}
async function ready(c: Redis) {
  if (c.status !== 'ready') await new Promise((r) => c.once('ready', r));
}

type Val = { n: string };
function origin(delayMs: number) {
  const s = { calls: 0, active: 0, maxActive: 0 };
  const load = async (k: string): Promise<Loaded<Val>> => {
    s.calls++;
    s.active++;
    s.maxActive = Math.max(s.maxActive, s.active);
    await sleep(delayMs);
    s.active--;
    return { value: { n: k }, version: 1 };
  };
  return { s, load };
}

function make(name: string, redis: Redis | null, load: CacheAsideOptions<Val>['load'], over: Partial<CacheAsideOptions<Val>> = {}) {
  return new CacheAside<Val>(
    {
      name,
      l1: { maxEntries: 1000, ttlMs: 60_000 },
      ttlMs: 60_000,
      jitter: 0.2,
      negativeTtlMs: 5_000,
      staleMaxAgeMs: 60_000,
      refreshAhead: false,
      singleFlight: true,
      crossNodeLease: false,
      originConcurrency: 64,
      originQueueTimeoutMs: 5_000,
      originTimeoutMs: 2_000,
      staleRetryMs: 1_000,
      load,
      ...over,
    },
    { l2: redis ? redisL2(redis) : undefined },
  );
}

const fresh = () => `it-${randomUUID().slice(0, 8)}`;

beforeAll(async () => {
  await setProxy(true);
});

afterAll(async () => {
  await setProxy(true);
  await Promise.all(clients.map((c) => closeRedis(c)));
});

describe('redis-cache L2 (S5-F5)', () => {
  it('scripts: populate is refused below ver:key, invalidate never lowers it, the lease is owner-checked', async () => {
    const r = client();
    await ready(r);
    const l2 = redisL2(r);
    const k = `${fresh()}:acme`;
    expect(await l2.populate(k, `ver:${k}`, '{"v":1}', 4, 10_000)).toBe(true);
    await l2.invalidate(k, `ver:${k}`, 5, 20_000);
    expect(await r.get(k)).toBeNull();
    expect(await l2.populate(k, `ver:${k}`, '{"v":4}', 4, 10_000)).toBe(false);
    expect(await l2.populate(k, `ver:${k}`, '{"v":5}', 5, 10_000)).toBe(true);
    await l2.invalidate(k, `ver:${k}`, 3, 20_000);
    expect(await l2.getVersion(`ver:${k}`)).toBe(5);
    expect(await r.pttl(`ver:${k}`)).toBeGreaterThan(15_000);
    expect(await l2.acquireLease(`lock:${k}`, 'a', 5_000)).toBe(true);
    expect(await l2.acquireLease(`lock:${k}`, 'b', 5_000)).toBe(false);
    await l2.releaseLease(`lock:${k}`, 'b');
    expect(await r.get(`lock:${k}`)).toBe('a');
    await l2.releaseLease(`lock:${k}`, 'a');
    expect(await r.get(`lock:${k}`)).toBeNull();
    await r.del(k, `ver:${k}`);
  });

  it('two nodes, 500 concurrent cold misses each: 1 origin call with the lease, 1 per node without', async () => {
    for (const [lease, expected] of [
      [{ ttlMs: 2_000, waitMs: 1_000, pollMs: 10 }, 1],
      [false, 2],
    ] as const) {
      const name = fresh();
      const o = origin(100);
      const [ra, rb] = [client(), client()];
      await Promise.all([ready(ra), ready(rb)]);
      const a = make(name, ra, o.load, { crossNodeLease: lease });
      const b = make(name, rb, o.load, { crossNodeLease: lease });
      const got = await Promise.all([...Array.from({ length: 500 }, () => a.get('acme')), ...Array.from({ length: 500 }, () => b.get('acme'))]);
      expect(got.every((v) => v?.n === 'acme')).toBe(true);
      expect(o.s.calls).toBe(expected);
      // Both nodes now hit L1; L2 holds the entry with a jittered TTL in [48 s, 72 s].
      const pttl = await ra.pttl(`${name}:acme`);
      expect(pttl).toBeGreaterThan(40_000);
      expect(pttl).toBeLessThanOrEqual(72_000);
      await ra.del(`${name}:acme`);
    }
  });

  it('a third node reads the entry from L2 (no origin call), and an invalidation is seen by every node through L2', async () => {
    const name = fresh();
    const o = origin(5);
    const [ra, rb] = [client(), client()];
    await Promise.all([ready(ra), ready(rb)]);
    const a = make(name, ra, o.load, { l1: false });
    const b = make(name, rb, o.load, { l1: false });
    await a.get('acme');
    await b.get('acme');
    expect(o.s.calls).toBe(1);
    await a.invalidate('acme', 2);
    await b.get('acme'); // version 1 from the origin is refused by ver:key = 2: served, not cached
    expect(b.stats().counters.populate_rejected_l2).toBe(1);
    expect(await ra.exists(`${name}:acme`)).toBe(0);
    await ra.del(`ver:${name}:acme`);
  });

  it('L2 cut off (Toxiproxy): reads are still served from the origin, origin concurrency never exceeds the cap, it recovers', async () => {
    const name = fresh();
    const o = origin(10);
    const r = client(VIA_PROXY);
    await ready(r);
    const c = make(name, r, o.load, { originConcurrency: 4, crossNodeLease: { ttlMs: 1_000, waitMs: 200 } });
    await c.get('warm');
    await setProxy(false);
    const t0 = Date.now();
    const got = await Promise.all(Array.from({ length: 200 }, (_, i) => c.get(`k${i}`)));
    const ms = Date.now() - t0;
    expect(got.every((v, i) => v?.n === `k${i}`)).toBe(true);
    expect(o.s.maxActive).toBeLessThanOrEqual(4);
    expect(c.stats().originMaxActive).toBe(4);
    expect(c.stats().counters.l2_errors).toBeGreaterThan(0);
    expect(await c.get('warm')).toEqual({ n: 'warm' }); // L1 keeps serving
    // 200 loads / 4 slots x 10 ms ~ 0.5 s, plus failing L2 calls (fail fast: no offline queue).
    expect(ms).toBeLessThan(5_000);

    await setProxy(true);
    await ready(r);
    await c.get('after');
    await sleep(50);
    expect(await r.exists(`${name}:after`)).toBe(1);
    await r.del(`${name}:after`, `${name}:warm`);
  });
});
