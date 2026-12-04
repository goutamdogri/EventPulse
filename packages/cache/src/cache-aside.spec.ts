import { Registry } from '@prometheus-io/client';
import { CacheAside, CacheMetrics, CacheOriginError, CacheOverloadError, Lru, MemoryL2, cacheModePreset, jittered, parseCacheMode } from './index.js';
import type { CacheAsideOptions, Loaded } from './index.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

class FakeClock {
  t = 1_000_000;
  now = () => this.t;
  advance(ms: number) {
    this.t += ms;
  }
}

type Val = { name: string };

/** An origin with a call counter, an optional delay (real ms) and switchable failure. */
function origin(o: { delayMs?: number; versions?: Map<string, number>; missing?: Set<string> } = {}) {
  const versions = o.versions ?? new Map<string, number>();
  const calls: string[] = [];
  const state = { fail: false as boolean | Error, delayMs: o.delayMs ?? 0, calls, versions };
  const load = async (key: string): Promise<Loaded<Val> | null> => {
    calls.push(key);
    const ver = versions.get(key) ?? 1; // read BEFORE the delay: what a slow reader saw
    if (state.delayMs) await sleep(state.delayMs);
    if (state.fail) throw state.fail instanceof Error ? state.fail : new Error('db down');
    if (o.missing?.has(key)) return null;
    return { value: { name: `${key}@${ver}` }, version: ver };
  };
  return { state, load };
}

function cache(load: CacheAsideOptions<Val>['load'], over: Partial<CacheAsideOptions<Val>> = {}, deps: { l2?: MemoryL2; metrics?: CacheMetrics } = {}) {
  return new CacheAside<Val>(
    {
      name: 'cfg',
      l1: { maxEntries: 1000, ttlMs: 60_000 },
      ttlMs: 300_000,
      jitter: 0.2,
      negativeTtlMs: 30_000,
      staleMaxAgeMs: 60_000,
      refreshAhead: false,
      singleFlight: true,
      crossNodeLease: false,
      originConcurrency: 10_000,
      originQueueTimeoutMs: 1_000,
      originTimeoutMs: 2_000,
      staleRetryMs: 10,
      load,
      ...over,
    },
    deps,
  );
}

describe('jitter', () => {
  it('10 000 draws stay in [0.8, 1.2] x base and spread over the whole range', () => {
    const base = 300_000;
    const xs = Array.from({ length: 10_000 }, () => jittered(base, 0.2));
    expect(Math.min(...xs)).toBeGreaterThanOrEqual(0.8 * base);
    expect(Math.max(...xs)).toBeLessThanOrEqual(1.2 * base);
    expect(Math.min(...xs)).toBeLessThan(0.81 * base);
    expect(Math.max(...xs)).toBeGreaterThan(1.19 * base);
    const mean = xs.reduce((a, b) => a + b, 0) / xs.length;
    expect(Math.abs(mean / base - 1)).toBeLessThan(0.01);
    // Roughly uniform: each fifth of the range gets 20 % +- 2 %.
    const buckets = [0, 0, 0, 0, 0];
    for (const x of xs) buckets[Math.min(4, Math.floor(((x / base - 0.8) / 0.4) * 5))]++;
    for (const b of buckets) expect(Math.abs(b / xs.length - 0.2)).toBeLessThan(0.02);
  });

  it('jitter 0 is the base; out-of-range jitter is rejected', () => {
    expect(jittered(1000, 0)).toBe(1000);
    expect(() => jittered(1000, 1)).toThrow(RangeError);
    expect(() => jittered(1000, -0.1)).toThrow(RangeError);
  });

  it('CACHE_MODE presets', () => {
    expect(cacheModePreset('naive')).toEqual({ jitter: 0, singleFlight: false, refreshAhead: false, crossNodeLease: false });
    expect(cacheModePreset('singleflight')).toMatchObject({ jitter: 0.2, singleFlight: true, refreshAhead: false });
    expect(cacheModePreset('full')).toMatchObject({ singleFlight: true, refreshAhead: { beta: 1 }, crossNodeLease: { waitMs: 500 } });
    expect(parseCacheMode(undefined)).toBe('full');
    expect(() => parseCacheMode('fast')).toThrow(/CACHE_MODE/);
  });
});

describe('Lru', () => {
  it('evicts the least recently used', () => {
    const l = new Lru<string, number>(2);
    l.set('a', 1);
    l.set('b', 2);
    l.get('a');
    l.set('c', 3);
    expect([l.peek('a'), l.peek('b'), l.peek('c')]).toEqual([1, undefined, 3]);
  });
});

describe('CacheAside read path', () => {
  it('miss -> origin -> L1 and L2; then L1 hit; another node gets it from L2 and fills its L1', async () => {
    const clock = new FakeClock();
    const l2 = new MemoryL2(clock);
    const o = origin();
    const a = cache(o.load, { clock }, { l2 });
    const b = cache(o.load, { clock }, { l2 });
    expect(await a.get('acme')).toEqual({ name: 'acme@1' });
    expect(await a.get('acme')).toEqual({ name: 'acme@1' });
    expect(await b.get('acme')).toEqual({ name: 'acme@1' });
    expect(await b.get('acme')).toEqual({ name: 'acme@1' });
    expect(o.state.calls).toEqual(['acme']);
    expect(a.stats().counters).toMatchObject({ l1_miss: 1, l2_miss: 1, origin_found: 1, l1_hit: 1 });
    expect(b.stats().counters).toMatchObject({ l1_miss: 1, l2_hit: 1, l1_hit: 1 });
    expect(l2.data.has('cfg:acme')).toBe(true);
  });

  it('L1 is filled from L2 with at most the remaining L2 TTL', async () => {
    const clock = new FakeClock();
    const l2 = new MemoryL2(clock);
    const o = origin();
    const a = cache(o.load, { clock, l1: { maxEntries: 10, ttlMs: 600_000 } }, { l2 });
    await a.get('acme');
    const env = JSON.parse(l2.data.get('cfg:acme')!.v);
    clock.advance(200_000);
    const b = cache(o.load, { clock, l1: { maxEntries: 10, ttlMs: 600_000 } }, { l2 });
    await b.get('acme');
    const p = await b.peek('acme');
    expect(p.l1!.exp).toBe(env.exp); // L1 TTL 600 s +- 20 % is longer: capped by L2
    expect(p.l1!.exp - clock.now()).toBeLessThanOrEqual(1.2 * 300_000 - 200_000);
  });

  it('entries expire after their (jittered) TTL', async () => {
    const clock = new FakeClock();
    const o = origin();
    const c = cache(o.load, { clock, jitter: 0, l1: { maxEntries: 10, ttlMs: 60_000 } });
    await c.get('acme');
    clock.advance(59_999);
    await c.get('acme');
    expect(o.state.calls).toHaveLength(1);
    clock.advance(2);
    await c.get('acme');
    expect(o.state.calls).toHaveLength(2);
  });

  it('negative caching: "does not exist" is cached for negativeTtlMs (L1 and L2)', async () => {
    const clock = new FakeClock();
    const l2 = new MemoryL2(clock);
    const o = origin({ missing: new Set(['ghost']) });
    const c = cache(o.load, { clock, jitter: 0 }, { l2 });
    expect(await c.get('ghost')).toBeNull();
    expect(await c.get('ghost')).toBeNull();
    expect(o.state.calls).toEqual(['ghost']);
    expect(c.stats().counters.l1_negative).toBe(1);
    expect(JSON.parse(l2.data.get('cfg:ghost')!.v)).toMatchObject({ v: null, neg: 1 });
    clock.advance(30_001);
    expect(await c.get('ghost')).toBeNull();
    expect(o.state.calls).toEqual(['ghost', 'ghost']);
  });

  it('a negative answer with a version passes the version guard (revoked key after its invalidation)', async () => {
    const l2 = new MemoryL2();
    const c = cache(async () => ({ value: null, version: 7 }), {}, { l2 });
    await c.invalidate('k', 7);
    expect(await c.get('k')).toBeNull();
    expect((await c.peek('k')).l1).toMatchObject({ neg: true, ver: 7 });
    expect(JSON.parse(l2.data.get('cfg:k')!.v)).toMatchObject({ neg: 1, ver: 7 });
    expect(c.stats().counters.origin_not_found).toBe(1);
  });

  it('L1 stays bounded under a flood of random keys (penetration)', async () => {
    const o = origin({ missing: new Set() });
    const c = cache(async (k) => (o.state.calls.push(k), null), { l1: { maxEntries: 100, ttlMs: 60_000 } });
    for (let i = 0; i < 5_000; i++) await c.get(`rnd-${i}`);
    expect(c.stats().l1Entries).toBe(100);
  });

  it('codec: values survive the L2 round trip through encode / decode', async () => {
    const clock = new FakeClock();
    const l2 = new MemoryL2(clock);
    const codec = { encode: (v: Val) => v.name, decode: (x: unknown) => ({ name: String(x), decoded: true }) as Val };
    const o = origin();
    await cache(o.load, { clock, codec }, { l2 }).get('acme');
    expect(await cache(o.load, { clock, codec }, { l2 }).get('acme')).toEqual({ name: 'acme@1', decoded: true });
  });
});

describe('single-flight', () => {
  it('1000 concurrent get() on a cold key -> exactly 1 origin call', async () => {
    const o = origin({ delayMs: 20 });
    const c = cache(o.load, {}, { l2: new MemoryL2() });
    const r = await Promise.all(Array.from({ length: 1000 }, () => c.get('acme')));
    expect(o.state.calls).toHaveLength(1);
    expect(new Set(r.map((x) => x!.name))).toEqual(new Set(['acme@1']));
    expect(c.stats().counters.coalesced).toBe(999);
  });

  it('naive (no single-flight) -> 1000 origin calls', async () => {
    const o = origin({ delayMs: 20 });
    const c = cache(o.load, { ...cacheModePreset('naive') }, { l2: new MemoryL2() });
    await Promise.all(Array.from({ length: 1000 }, () => c.get('acme')));
    expect(o.state.calls).toHaveLength(1000);
  });

  it('a failed load is shared by its waiters and not cached', async () => {
    const o = origin({ delayMs: 10 });
    o.state.fail = true;
    const c = cache(o.load);
    const r = await Promise.allSettled(Array.from({ length: 50 }, () => c.get('acme')));
    expect(r.every((x) => x.status === 'rejected' && x.reason instanceof CacheOriginError)).toBe(true);
    expect(o.state.calls).toHaveLength(1);
    o.state.fail = false;
    expect(await c.get('acme')).toEqual({ name: 'acme@1' });
  });
});

describe('cross-node lease', () => {
  it('two nodes, 500 concurrent misses each: 1 origin call with the lease, 2 without', async () => {
    for (const [lease, expected] of [
      [{ ttlMs: 2_000, waitMs: 1_000, pollMs: 5 }, 1],
      [false, 2],
    ] as const) {
      const l2 = new MemoryL2();
      const o = origin({ delayMs: 50 });
      const a = cache(o.load, { crossNodeLease: lease }, { l2 });
      const b = cache(o.load, { crossNodeLease: lease }, { l2 });
      await Promise.all([...Array.from({ length: 500 }, () => a.get('acme')), ...Array.from({ length: 500 }, () => b.get('acme'))]);
      expect(o.state.calls).toHaveLength(expected);
      if (lease) {
        const s = [a.stats().counters, b.stats().counters];
        expect(s.map((x) => x.lease_acquired ?? 0).reduce((x, y) => x + y)).toBe(1);
        expect(s.map((x) => x.lease_filled ?? 0).reduce((x, y) => x + y)).toBe(1);
        expect(l2.data.has('lock:cfg:acme')).toBe(false); // released
      }
    }
  });

  it('the lease holder dies: the others wait waitMs, then load themselves (never block forever)', async () => {
    const l2 = new MemoryL2();
    await l2.acquireLease('lock:cfg:acme', 'dead-node', 10_000);
    const o = origin();
    const c = cache(o.load, { crossNodeLease: { ttlMs: 10_000, waitMs: 60, pollMs: 10 } }, { l2 });
    const t0 = Date.now();
    expect(await c.get('acme')).toEqual({ name: 'acme@1' });
    expect(Date.now() - t0).toBeGreaterThanOrEqual(55);
    expect(c.stats().counters.lease_timeout).toBe(1);
  });
});

describe('LoadContext.minVersion (S6-F2: loaders that may read a lagging replica)', () => {
  it('the loader is told the highest version announced by invalidations of that key on this node', async () => {
    const seen: number[] = [];
    const c = cache(async (key, ctx) => {
      seen.push(ctx.minVersion);
      return { value: { name: key }, version: Math.max(ctx.minVersion, 1) };
    });
    await c.get('acme');
    await c.invalidate('acme', 7);
    await c.get('acme');
    await c.invalidate('acme', 5); // an older (reordered) event does not lower it
    await c.get('acme');
    await c.invalidate('acme', null, 'manual'); // unversioned: no new requirement
    await c.get('acme');
    await c.get('other');
    expect(seen).toEqual([0, 7, 7, 7, 0]);
  });

  it('a loader that honours it never returns the replaced version, so the caller is not served it either', async () => {
    const replicaVersion = 4; // the replica has not replayed the write yet
    const primaryVersion = 5;
    const c = cache(async (key, ctx) => {
      const v = replicaVersion >= ctx.minVersion ? replicaVersion : primaryVersion; // what ReadRouter minVersion does
      return { value: { name: `${key}@${v}` }, version: v };
    });
    expect(await c.get('acme')).toEqual({ name: 'acme@4' });
    await c.invalidate('acme', 5);
    expect(await c.get('acme')).toEqual({ name: 'acme@5' });
    expect((await c.peek('acme')).l1?.ver).toBe(5);
  });
});

describe('version-guarded populate (lost-update race)', () => {
  it('a slow load of version 4 that finishes after invalidate(5) is returned but not cached, in L1 or L2', async () => {
    const l2 = new MemoryL2();
    const versions = new Map([['acme', 4]]);
    const o = origin({ delayMs: 50, versions });
    const c = cache(o.load, {}, { l2 });
    const slow = c.get('acme'); // reads version 4, then sleeps
    await sleep(10);
    versions.set('acme', 5); // the admin write commits ...
    await c.invalidate('acme', 5); // ... and its invalidation arrives before the slow reader populates
    expect(await slow).toEqual({ name: 'acme@4' });
    expect((await c.peek('acme')).l1).toBeNull();
    expect(l2.data.has('cfg:acme')).toBe(false);
    expect(c.stats().counters).toMatchObject({ populate_rejected_l1: 1, populate_rejected_l2: 1 });
    expect(await c.get('acme')).toEqual({ name: 'acme@5' });
    expect((await c.peek('acme')).l1?.ver).toBe(5);
  });

  it('L2 refuses an older version from ANOTHER node (ver:key), even though that node never saw the invalidation', async () => {
    const l2 = new MemoryL2();
    const versions = new Map([['acme', 4]]);
    const o = origin({ delayMs: 50, versions });
    const slowNode = cache(o.load, {}, { l2 });
    const otherNode = cache(o.load, {}, { l2 });
    const slow = slowNode.get('acme');
    await sleep(10);
    versions.set('acme', 5);
    await otherNode.invalidate('acme', 5);
    await slow;
    expect(l2.data.has('cfg:acme')).toBe(false);
    expect(slowNode.stats().counters.populate_rejected_l2).toBe(1);
    expect(await l2.getVersion('ver:cfg:acme')).toBe(5);
    await otherNode.invalidate('acme', 3); // never lowers the guard
    expect(await l2.getVersion('ver:cfg:acme')).toBe(5);
  });

  it('an unversioned invalidation during a load keeps that load out of L1', async () => {
    const o = origin({ delayMs: 30 });
    const c = cache(o.load);
    const p = c.get('acme');
    await sleep(5);
    await c.invalidate('acme');
    await p;
    expect((await c.peek('acme')).l1).toBeNull();
    await c.get('acme');
    expect((await c.peek('acme')).l1).not.toBeNull();
  });

  it('invalidate drops L1 and L2; a get() after it does not join the old load', async () => {
    const l2 = new MemoryL2();
    const versions = new Map([['acme', 1]]);
    const o = origin({ delayMs: 30, versions });
    const c = cache(o.load, {}, { l2 });
    await c.get('acme');
    const old = c.get('acme'); // L1 hit
    versions.set('acme', 2);
    await c.invalidate('acme', 2);
    expect(await old).toEqual({ name: 'acme@1' });
    expect(l2.data.has('cfg:acme')).toBe(false);
    expect(await c.get('acme')).toEqual({ name: 'acme@2' });
  });

  it('clearL1 empties L1 and keeps in-flight loads out of it', async () => {
    const o = origin({ delayMs: 30 });
    const c = cache(o.load);
    await c.get('a');
    const p = c.get('b');
    c.clearL1();
    await p;
    expect(c.stats().l1Entries).toBe(0);
  });
});

describe('failures', () => {
  it('stale-while-error: an expired entry within staleMaxAgeMs is served when the origin fails, then refreshed in the background', async () => {
    const clock = new FakeClock();
    const o = origin();
    const c = cache(o.load, { clock, jitter: 0, ttlMs: 10_000, l1: { maxEntries: 10, ttlMs: 10_000 }, staleMaxAgeMs: 60_000, staleRetryMs: 20 });
    await c.get('acme');
    clock.advance(30_000);
    o.state.fail = true;
    expect(await c.get('acme')).toEqual({ name: 'acme@1' });
    expect(c.stats().counters).toMatchObject({ stale_served: 1, l1_stale: 1, origin_error: 1 });
    o.state.fail = false;
    await sleep(60);
    expect(o.state.calls).toHaveLength(3); // initial, failed, background retry
    expect((await c.peek('acme')).l1!.exp).toBeGreaterThan(clock.now());
    c.close();
  });

  it('beyond staleMaxAgeMs the origin error is thrown', async () => {
    const clock = new FakeClock();
    const o = origin();
    const c = cache(o.load, { clock, jitter: 0, ttlMs: 10_000, l1: { maxEntries: 10, ttlMs: 10_000 }, staleMaxAgeMs: 60_000 });
    await c.get('acme');
    clock.advance(10_000 + 60_001);
    o.state.fail = true;
    await expect(c.get('acme')).rejects.toBeInstanceOf(CacheOriginError);
  });

  it('origin timeout -> CacheOriginError(timedOut)', async () => {
    const o = origin({ delayMs: 200 });
    const c = cache(o.load, { originTimeoutMs: 30 });
    const e = await c.get('acme').catch((x: unknown) => x);
    expect(e).toBeInstanceOf(CacheOriginError);
    expect((e as CacheOriginError).timedOut).toBe(true);
  });

  it('L2 down: reads are served from the origin, errors counted, never thrown', async () => {
    const l2 = new MemoryL2();
    l2.down = true;
    const o = origin();
    const c = cache(o.load, { crossNodeLease: { ttlMs: 1_000, waitMs: 100 } }, { l2 });
    expect(await c.get('acme')).toEqual({ name: 'acme@1' });
    await c.invalidate('acme', 2);
    expect(c.stats().counters.l2_errors).toBeGreaterThanOrEqual(3); // get, lease, populate, invalidate
  });

  it('origin concurrency cap: 200 distinct cold keys, L2 down -> never more than 4 loads at once; queue timeout -> overload', async () => {
    const l2 = new MemoryL2();
    l2.down = true;
    const o = origin({ delayMs: 5 });
    const c = cache(o.load, { originConcurrency: 4, originQueueTimeoutMs: 5_000 }, { l2 });
    await Promise.all(Array.from({ length: 200 }, (_, i) => c.get(`k${i}`)));
    expect(c.stats().originMaxActive).toBe(4);
    expect(o.state.calls).toHaveLength(200);

    const slow = origin({ delayMs: 200 });
    const d = cache(slow.load, { originConcurrency: 2, originQueueTimeoutMs: 20 });
    const r = await Promise.allSettled(Array.from({ length: 5 }, (_, i) => d.get(`k${i}`)));
    expect(r.filter((x) => x.status === 'fulfilled')).toHaveLength(2);
    expect(r.filter((x) => x.status === 'rejected' && x.reason instanceof CacheOverloadError)).toHaveLength(3);
    expect(d.stats().counters.origin_overload).toBe(3);
  });

  it('overload with a stale entry: the stale entry is served', async () => {
    const clock = new FakeClock();
    const slow = origin({ delayMs: 100 });
    const c = cache(slow.load, { clock, jitter: 0, ttlMs: 1_000, l1: { maxEntries: 10, ttlMs: 1_000 }, originConcurrency: 1, originQueueTimeoutMs: 10, staleRetryMs: 1_000 });
    slow.state.delayMs = 0;
    await c.get('a');
    clock.advance(2_000);
    slow.state.delayMs = 100;
    const blocker = c.get('b'); // takes the only slot
    expect(await c.get('a')).toEqual({ name: 'a@1' });
    expect(c.stats().counters.stale_served).toBe(1);
    await blocker;
    c.close();
  });
});

describe('refresh-ahead (XFetch)', () => {
  it('refreshes before expiry in the background; the caller gets the cached value at once', async () => {
    const clock = new FakeClock();
    const o = origin();
    const load: CacheAsideOptions<Val>['load'] = async (k) => {
      clock.advance(50); // the load "takes" 50 ms: delta for XFetch
      return o.load(k);
    };
    const c = cache(load, { clock, jitter: 0, ttlMs: 10_000, l1: { maxEntries: 10, ttlMs: 10_000 }, refreshAhead: { beta: 1 }, random: () => 0.5 });
    await c.get('acme');
    // now - d * beta * ln(0.5) = now + 34.7 ms: triggers only within ~35 ms of expiry.
    clock.advance(9_000);
    await c.get('acme');
    expect(o.state.calls).toHaveLength(1);
    clock.advance(970); // exp = t0 + 50 (load) + 10 000; now = t0 + 50 + 9 000 + 970: 30 ms before expiry
    expect(await c.get('acme')).toEqual({ name: 'acme@1' });
    await sleep(5);
    expect(o.state.calls).toHaveLength(2);
    expect(c.stats().counters.refresh_ahead).toBe(1);
  });

  it('off: no early refresh', async () => {
    const clock = new FakeClock();
    const o = origin();
    const c = cache(o.load, { clock, jitter: 0, ttlMs: 10_000, l1: { maxEntries: 10, ttlMs: 10_000 }, refreshAhead: false, random: () => 0 });
    await c.get('acme');
    clock.advance(9_999);
    await c.get('acme');
    await sleep(5);
    expect(o.state.calls).toHaveLength(1);
  });
});

describe('metrics', () => {
  it('exports the ep_cache_ series with the cache label', async () => {
    const reg = new Registry();
    const metrics = new CacheMetrics(reg);
    const o = origin({ missing: new Set(['x']) });
    const c = cache(o.load, {}, { l2: new MemoryL2(), metrics });
    await c.get('acme');
    await c.get('acme');
    await c.get('x');
    await c.invalidate('acme', 2);
    const text = await reg.metrics();
    expect(text).toMatch(/ep_cache_requests_total\{cache="cfg",level="l1",result="hit"\} 1/);
    expect(text).toMatch(/ep_cache_origin_loads_total\{cache="cfg",outcome="not_found"\} 1/);
    expect(text).toMatch(/ep_cache_invalidations_total\{cache="cfg",source="event"\} 1/);
    expect(text).toMatch(/ep_cache_ttl_seconds_count\{cache="cfg",level="l2",kind="negative"\} 1/);
    expect(text).toMatch(/ep_cache_l1_entries\{cache="cfg"\} 1/);
  });
});
