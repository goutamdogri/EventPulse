// Stage 6 (step 5a, S6-F5): limiter buckets and cache keys on Redis rings, against the real ring nodes
// (redis-rl-1..4 :6401-6404, redis-cache-1..3 :6411-6413), database 15 (flushed before each test), and Toxiproxy
// (:164xx -> the same nodes, `make toxiproxy`) for the node-cut test.
//
//   - keys spread over the nodes per the ring; a tenant's keys (bucket, sliding-log sequence, lease) on one node
//   - add redis-rl-4 under limited traffic: immediate = at most one extra burst per moved tenant; dual-read = no
//     over-admission (state moved on first touch, concurrent first touches move it once); drain = node ends empty
//     with every bucket preserved
//   - cache: add / remove a node with each strategy: origin load bounded (dual-read: none for moved keys)
//   - invalidation in the window deletes on both owners; no stale value served after it (late populate refused)
//   - one node cut: only its tenants fall back (per-node breaker); the rest keep exact Redis decisions
//   - the follower applies a newer epoch from the rings file and ignores a bad edit
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Registry } from '@prometheus-io/client';
import { CacheAside, CacheMetrics, routedL2 } from '@eventpulse/cache';
import type { Loaded } from '@eventpulse/cache';
import { nextMembership } from '@eventpulse/hashring';
import type { Membership } from '@eventpulse/hashring';
import { LeaseLimiter, LimiterMetrics, RedisLeaseSource, RedisLimiter, ResilientLimiter, limiterKey, resilientConfigFromEnv } from '@eventpulse/ratelimit';
import type { LimitSpec } from '@eventpulse/ratelimit';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { RingMetrics, RingRedis, drainNode, nodeConfigResolver, openRing, ringsConfigFromEnv } from '@eventpulse/redis-ring';
import type { ReshardStrategy, RingsFile } from '@eventpulse/redis-ring';

const DB = 15;
const TOXI = process.env.TOXI_URL ?? 'http://localhost:8474';
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const ADDR: Record<string, string> = {
  'redis-rl-1': 'redis://localhost:6401',
  'redis-rl-2': 'redis://localhost:6402',
  'redis-rl-3': 'redis://localhost:6403',
  'redis-rl-4': 'redis://localhost:6404',
  'redis-cache-1': 'redis://localhost:6411',
  'redis-cache-2': 'redis://localhost:6412',
  'redis-cache-3': 'redis://localhost:6413',
};
const VIA_TOXI = Object.fromEntries(Object.entries(ADDR).map(([n, u]) => [n, u.replace(/:(\d+)$/, (_, p) => `:1${p}`)]));
const BASE = { ...redisConfigFromEnv({}), commandTimeoutMs: 500, connectTimeoutMs: 500 };
const env = ringsConfigFromEnv({ REDIS_RING_DB: String(DB) });

const membership = (ringId: string, ids: string[], epoch = 1): Membership => ({
  ringId,
  epoch,
  vnodesPerWeight: 256,
  hash: 'murmur3',
  nodes: ids.map((id) => ({ id, weight: 1, state: 'active' as const })),
});
const LIMITER3 = membership('limiter', ['redis-rl-1', 'redis-rl-2', 'redis-rl-3']);
const CACHE2 = membership('cache', ['redis-cache-1', 'redis-cache-2']);

const rings: RingRedis[] = [];
async function ring(m: Membership, strategy: ReshardStrategy = 'dual-read', o: { addresses?: Record<string, string>; metrics?: RingMetrics; windowMs?: number } = {}): Promise<RingRedis> {
  const r = new RingRedis({
    ringId: m.ringId,
    membership: m,
    nodeConfig: nodeConfigResolver(BASE, env, () => o.addresses ?? ADDR),
    profile: 'hot',
    clientName: `it-${m.ringId}`,
    strategy,
    dualReadWindowMs: o.windowMs ?? 60_000,
    metrics: o.metrics,
  });
  rings.push(r);
  await r.ready();
  return r;
}

const direct = new Map<string, Redis>();
function node(id: string): Redis {
  let c = direct.get(id);
  if (!c) {
    c = createRedis(nodeConfigResolver(BASE, env, () => ADDR)(id), { profile: 'background', name: `it-direct-${id}` });
    direct.set(id, c);
  }
  return c;
}
const dbsize = (id: string) => node(id).dbsize();

const setProxy = async (name: string, enabled: boolean) => {
  const r = await fetch(`${TOXI}/proxies/${name}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ enabled }) });
  if (!r.ok) throw new Error(`toxiproxy proxy "${name}": ${r.status} (run \`make toxiproxy\`)`);
};

beforeEach(async () => {
  await Promise.all(Object.keys(ADDR).map((id) => node(id).flushdb()));
});

afterAll(async () => {
  await setProxy('redis-rl-2', true).catch(() => undefined);
  await Promise.all(rings.map((r) => r.close()));
  await Promise.all([...direct.values()].map((c) => closeRedis(c)));
});

const tenants = (n: number, p = 't') => Array.from({ length: n }, (_, i) => `${p}${String(i).padStart(4, '0')}`);
// almost no refill during a test: the burst is the whole budget
const SPEC: LimitSpec = { ratePerS: 0.01, burst: 10 };

async function allowed(lim: { consume(k: string, s: LimitSpec): Promise<{ allowed: boolean }> }, t: string, n: number): Promise<number> {
  let a = 0;
  for (let i = 0; i < n; i++) if ((await lim.consume(t, SPEC)).allowed) a++;
  return a;
}

describe('limiter ring: placement', () => {
  it('spreads tenants over the three nodes per the ring; all keys of a tenant on its node', async () => {
    const r = await ring(LIMITER3);
    const tb = new RedisLimiter('token', r);
    const sl = new RedisLimiter('sliding-log', r);
    const ts = tenants(600);
    for (const t of ts) {
      await tb.consume(t, SPEC);
      await sl.consume(t, { ...SPEC, windowMs: 60_000 });
    }
    const sizes = await Promise.all(['redis-rl-1', 'redis-rl-2', 'redis-rl-3'].map(dbsize));
    expect(sizes.reduce((a, b) => a + b, 0)).toBe(600 * 3); // rl:tb, rl:sl, rl:sl:seq
    for (const s of sizes) expect(s / 1800).toBeGreaterThan(0.25); // ~1/3 each
    expect(await dbsize('redis-rl-4')).toBe(0);
    for (const t of ts.slice(0, 50)) {
      const owner = node(r.nodeFor(t));
      expect(await owner.exists(limiterKey('token', t), limiterKey('sliding-log', t), `${limiterKey('sliding-log', t)}:seq`)).toBe(3);
    }
  });

  it('the lease limiter takes from the same bucket, on the same node', async () => {
    const r = await ring(LIMITER3);
    const lease = new LeaseLimiter({ source: new RedisLeaseSource(r), size: 5, ttlMs: 1_000 });
    await lease.consume('acme', SPEC);
    expect(await node(r.nodeFor('acme')).exists(limiterKey('token', 'acme'))).toBe(1);
    expect(await allowed(new RedisLimiter('token', r), 'acme', 10)).toBe(5); // 10 - the lease of 5
  });
});

describe('limiter ring: adding redis-rl-4 under limited traffic', () => {
  async function addUnderTraffic(strategy: ReshardStrategy) {
    const metrics = new RingMetrics(new Registry());
    const r = await ring(LIMITER3, strategy, { metrics });
    const lim = new RedisLimiter('token', r);
    const ts = tenants(300);
    for (const t of ts) expect(await allowed(lim, t, 12)).toBe(10); // every bucket spent
    const before = new Map(ts.map((t) => [t, r.nodeFor(t)]));
    expect(await r.applyMembershipWhenReady(nextMembership(LIMITER3, { op: 'add', id: 'redis-rl-4' }))).toBe('applied');
    const moved = ts.filter((t) => r.nodeFor(t) !== before.get(t));
    expect(moved.every((t) => r.nodeFor(t) === 'redis-rl-4')).toBe(true);
    expect(moved.length / ts.length).toBeGreaterThan(0.15);
    // a burst of concurrent first touches per moved tenant: the move must happen once
    const extra = await Promise.all(moved.map(async (t) => (await Promise.all(Array.from({ length: 12 }, () => lim.consume(t, SPEC)))).filter((d) => d.allowed).length));
    const stayed = ts.filter((t) => !moved.includes(t));
    const extraStayed = await Promise.all(stayed.slice(0, 50).map((t) => allowed(lim, t, 3)));
    return { r, moved, extra, extraStayed, metrics };
  }

  it('[G31.immediate] immediate: a moved tenant gets at most one extra burst (a full bucket), counted as a state reset', async () => {
    const { moved, extra, extraStayed, metrics } = await addUnderTraffic('immediate');
    expect(Math.max(...extra)).toBeLessThanOrEqual(SPEC.burst);
    expect(extra.filter((x) => x === SPEC.burst).length).toBe(moved.length); // the reset is real, and bounded
    expect(extraStayed.every((x) => x === 0)).toBe(true);
    const text = await metrics.stateReset.get();
    expect(text.values.find((v) => v.labels.reason === 'moved_no_state')?.value).toBe(moved.length);
  });

  it('[G31.dual-read] dual-read: the bucket moves with the tenant: no over-admission, old copies deleted', async () => {
    const { moved, extra, extraStayed, metrics } = await addUnderTraffic('dual-read');
    expect(Math.max(...extra)).toBe(0);
    expect(extraStayed.every((x) => x === 0)).toBe(true);
    const m = await metrics.stateMigrated.get();
    expect(m.values.find((v) => v.labels.result === 'migrated')?.value).toBe(moved.length);
    expect(await dbsize('redis-rl-4')).toBe(moved.length);
    for (const t of moved.slice(0, 20)) {
      expect(await node('redis-rl-4').exists(limiterKey('token', t))).toBe(1);
      for (const id of ['redis-rl-1', 'redis-rl-2', 'redis-rl-3']) expect(await node(id).exists(limiterKey('token', t))).toBe(0);
    }
  });

  it('[G31.stale-epoch] dual-read: a process still on the old epoch over-admits only what it serves before it catches up', async () => {
    const a = await ring(LIMITER3, 'dual-read');
    const b = await ring(LIMITER3, 'dual-read'); // a second process, behind by one poll
    const la = new RedisLimiter('token', a);
    const lb = new RedisLimiter('token', b);
    const ts = tenants(150, 'skew');
    for (const t of ts) await allowed(la, t, 6); // 4 tokens left each
    const next = nextMembership(LIMITER3, { op: 'add', id: 'redis-rl-4' });
    await a.applyMembershipWhenReady(next);
    const moved = ts.filter((t) => a.nodeFor(t) === 'redis-rl-4');
    // a moves the state on first touch; b (old epoch) keeps writing the OLD owner for one request per tenant
    let total = 0;
    for (const t of moved) {
      total += await allowed(la, t, 1);
      total += await allowed(lb, t, 1);
    }
    await b.applyMembershipWhenReady(next);
    for (const t of moved) total += await allowed(lb, t, 5) + (await allowed(la, t, 5));
    // budget left per tenant was 4; b's stale request recreated a full bucket on the old owner, but it never reaches
    // the new owner again (moved once per process per window, and b finds the new owner's state present)
    expect(total).toBeLessThanOrEqual(moved.length * (4 + 1));
  });
});

describe('limiter ring: draining a node', () => {
  it('[G31.drain] drain + mover: the node ends empty, every bucket kept on its new owner, live traffic consistent', async () => {
    const r = await ring(LIMITER3, 'drain');
    const lim = new RedisLimiter('token', r);
    const ts = tenants(400, 'dr');
    for (const t of ts) await allowed(lim, t, 7); // 3 tokens left each
    const onRl1 = ts.filter((t) => r.nodeFor(t) === 'redis-rl-1');
    const drained = nextMembership(LIMITER3, { op: 'drain', id: 'redis-rl-1' });
    await r.applyMembershipWhenReady(drained);
    // live traffic during the drain: half of rl-1's tenants are touched (moved on first touch) ...
    for (const t of onRl1.slice(0, onRl1.length / 2)) expect(await allowed(lim, t, 1)).toBe(1);
    // ... the mover catches the rest
    const p = await drainNode({ node: 'redis-rl-1', source: node('redis-rl-1'), ring: r.current, clientOf: (n) => node(n), pauseMs: 20 });
    expect(p.remaining).toBe(0);
    expect(await dbsize('redis-rl-1')).toBe(0);
    expect(p.moved).toBeGreaterThan(0);
    // nobody was given a full bucket: touched tenants have 2 left, the others 3
    let left = 0;
    for (const t of onRl1) left += await allowed(lim, t, 5);
    expect(left).toBe(Math.ceil(onRl1.length / 2) * 3 + Math.floor(onRl1.length / 2) * 2);
    await r.applyMembershipWhenReady(nextMembership(drained, { op: 'remove', id: 'redis-rl-1' }));
    expect(r.nodes()).not.toContain('redis-rl-1');
  });
});

describe('cache ring', () => {
  type Val = { n: string; v: number };
  function cacheOn(r: RingRedis, name: string, version = { v: 1 }) {
    const s = { calls: 0, active: 0, maxActive: 0 };
    const load = async (k: string): Promise<Loaded<Val>> => {
      s.calls++;
      s.active = s.active + 1;
      s.maxActive = Math.max(s.maxActive, s.active);
      await sleep(2);
      s.active--;
      return { value: { n: k, v: version.v }, version: version.v };
    };
    const metrics = new CacheMetrics(new Registry());
    const cache = new CacheAside<Val>(
      { name, l1: false, ttlMs: 60_000, jitter: 0, negativeTtlMs: 5_000, staleMaxAgeMs: 60_000, refreshAhead: false, singleFlight: true, crossNodeLease: false, originConcurrency: 8, originQueueTimeoutMs: 5_000, originTimeoutMs: 2_000, staleRetryMs: 1_000, load },
      { l2: routedL2(r, { metrics }), metrics },
    );
    return { cache, s, metrics };
  }
  const keys = tenants(400, 'k');

  it('entries, version guards and leases spread over the nodes, each entry with its guard', async () => {
    const r = await ring(CACHE2);
    const { cache } = cacheOn(r, 'cfgit');
    for (const k of keys) await cache.get(k);
    await cache.invalidate(keys[0], 2);
    const [a, b] = await Promise.all(['redis-cache-1', 'redis-cache-2'].map(dbsize));
    expect(a + b).toBe(keys.length - 1 + 1); // entry deleted, its ver: guard written
    expect(Math.min(a, b) / (a + b)).toBeGreaterThan(0.35);
    expect(await node(r.nodeFor(`cfgit:${keys[0]}`)).exists(`ver:cfgit:${keys[0]}`)).toBe(1);
  });

  it.each(['immediate', 'dual-read'] as const)('%s: adding redis-cache-3: origin loads bounded, concurrency under the cap', async (strategy) => {
    const r = await ring(CACHE2, strategy);
    const warm = cacheOn(r, `c${strategy.replace('-', '')}`);
    for (const k of keys) await warm.cache.get(k);
    await r.applyMembershipWhenReady(nextMembership(CACHE2, { op: 'add', id: 'redis-cache-3' }));
    const moved = keys.filter((k) => r.nodeFor(`c${strategy.replace('-', '')}:${k}`) === 'redis-cache-3');
    expect(moved.length).toBeGreaterThan(50);
    // another process (no L1 state) reads everything at once
    const cold = cacheOn(r, `c${strategy.replace('-', '')}`);
    await Promise.all(keys.map((k) => cold.cache.get(k)));
    expect(cold.s.maxActive).toBeLessThanOrEqual(8); // the origin cap
    const fb = (await cold.metrics.reshardFallback.get()).values;
    if (strategy === 'immediate') {
      expect(cold.s.calls).toBe(moved.length); // every moved key is a miss -> one origin load each
      expect(fb).toHaveLength(0);
    } else {
      expect(cold.s.calls).toBe(0); // every moved key found on the previous owner and adopted
      expect(fb.find((v) => v.labels.result === 'hit')?.value).toBe(moved.length);
      expect(await dbsize('redis-cache-3')).toBe(moved.length);
    }
  });

  it('dual-read: removing a node: its keys are read from it during the window, then the node can go', async () => {
    const three = membership('cache', ['redis-cache-1', 'redis-cache-2', 'redis-cache-3']);
    const r = await ring(three, 'dual-read');
    const warm = cacheOn(r, 'crem');
    for (const k of keys) await warm.cache.get(k);
    const on3 = keys.filter((k) => r.nodeFor(`crem:${k}`) === 'redis-cache-3');
    await r.applyMembershipWhenReady(nextMembership(three, { op: 'remove', id: 'redis-cache-3' }));
    const cold = cacheOn(r, 'crem');
    await Promise.all(keys.map((k) => cold.cache.get(k)));
    expect(cold.s.calls).toBe(0);
    expect(on3.length).toBeGreaterThan(50);
  });

  it('[G31.cache-invalidation] an invalidation in the window deletes on both owners; nothing stale is served or repopulated after it', async () => {
    const version = { v: 1 };
    const r = await ring(CACHE2, 'dual-read');
    const oldEpoch = await ring(CACHE2, 'dual-read'); // a process that has not applied the change yet
    const a = cacheOn(r, 'cinv', version);
    for (const k of keys) await a.cache.get(k);
    await r.applyMembershipWhenReady(nextMembership(CACHE2, { op: 'add', id: 'redis-cache-3' }));
    const k = keys.find((x) => r.nodeFor(`cinv:${x}`) === 'redis-cache-3')!;
    const old = r.previousFor(`cinv:${k}`)!.node;
    // a dual read already adopted the entry on the new owner
    const b = cacheOn(r, 'cinv', version);
    expect((await b.cache.get(k))?.v).toBe(1);
    expect(await node('redis-cache-3').exists(`cinv:${k}`)).toBe(1);
    // the change commits version 2, the invalidation runs in the window
    version.v = 2;
    await b.cache.invalidate(k, 2);
    for (const n of ['redis-cache-3', old]) {
      expect(await node(n).exists(`cinv:${k}`)).toBe(0);
      expect(await node(n).get(`ver:cinv:${k}`)).toBe('2');
    }
    // a late populate of version 1 by the process still on the old epoch is refused on the old owner
    const late = routedL2(oldEpoch);
    expect(await late.populate(`cinv:${k}`, `ver:cinv:${k}`, JSON.stringify({ v: { n: k, v: 1 }, ver: 1, exp: Date.now() + 60_000 }), 1, 60_000)).toBe(false);
    // even a stale entry planted on the old owner behind the guard's back is not served by a dual read
    await node(old).set(`cinv:${k}`, JSON.stringify({ v: { n: k, v: 1 }, ver: 1, exp: Date.now() + 60_000 }), 'PX', 60_000);
    await node('redis-cache-3').del(`ver:cinv:${k}`); // even with the new owner's guard evicted (allkeys-lru)
    const c = cacheOn(r, 'cinv', version);
    expect((await c.cache.get(k))?.v).toBe(2);
    expect(c.s.calls).toBe(1);
    expect((await c.metrics.reshardFallback.get()).values.find((v) => v.labels.result === 'stale')?.value).toBe(1);
  });
});

describe('a ring node cut (Toxiproxy)', () => {
  it('only the tenants of the cut node fall back; the others keep exact Redis decisions', async () => {
    const r = await ring(LIMITER3, 'dual-read', { addresses: VIA_TOXI });
    const registry = new Registry();
    const metrics = new LimiterMetrics(registry);
    const lim = new ResilientLimiter(new RedisLimiter('token', r), { ...resilientConfigFromEnv({}, 'open'), timeoutMs: 500, name: 'it', metrics, partitionOf: (k) => r.nodeFor(k) });
    const ts = tenants(120, 'cut');
    for (const t of ts) await lim.consume(t, SPEC); // connect every node
    try {
      await setProxy('redis-rl-2', false);
      await sleep(200);
      const sources = new Map<string, string>();
      for (const t of ts) sources.set(t, (await lim.consume(t, SPEC)).source);
      for (const t of ts) expect(sources.get(t)).toBe(r.nodeFor(t) === 'redis-rl-2' ? 'failopen' : 'redis');
      expect(lim.breakerStates()['redis-rl-2']).toBe('open');
      expect(lim.breakerStates()['redis-rl-1']).toBe('closed');
      expect(r.status()).toMatch(/degraded\(.*redis-rl-2/);
    } finally {
      await setProxy('redis-rl-2', true);
    }
  });
});

describe('membership from the rings file', () => {
  it('the follower applies a newer epoch, ignores a bad edit, and keeps routing', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'rings-'));
    const file = join(dir, 'rings.json');
    const f: RingsFile = { addresses: ADDR, rings: { limiter: LIMITER3, cache: CACHE2 } };
    writeFileSync(file, JSON.stringify(f));
    const fol = openRing({ ringId: 'limiter', config: { ...env, file, pollMs: 60_000 }, base: BASE, profile: 'hot', clientName: 'it-follow' });
    rings.push(fol.ring);
    fol.stop();
    await fol.ring.ready();
    expect(fol.ring.epoch).toBe(1);
    await sleep(20);
    writeFileSync(file, JSON.stringify({ ...f, rings: { ...f.rings, limiter: nextMembership(LIMITER3, { op: 'add', id: 'redis-rl-4' }) } }));
    expect(await fol.poll()).toBe('applied');
    expect(fol.ring.nodes()).toContain('redis-rl-4');
    await sleep(20);
    writeFileSync(file, '{ not json');
    expect(await fol.poll()).toBe('error');
    expect(fol.ring.epoch).toBe(2);
    expect(fol.status().lastError).toMatch(/not JSON/);
    expect(await new RedisLimiter('token', fol.ring).consume('acme', SPEC)).toMatchObject({ allowed: true });
  });
});
