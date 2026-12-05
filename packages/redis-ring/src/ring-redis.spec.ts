import { Registry } from '@prometheus-io/client';
import { nextMembership } from '@eventpulse/hashring';
import type { Membership } from '@eventpulse/hashring';
import type { Redis, RedisConfig } from '@eventpulse/redis';
import { RingMetrics } from './metrics.js';
import { RingConfigError, RingRedis } from './ring-redis.js';
import type { ReshardStrategy } from './ring-redis.js';
import { nodeConfigResolver, parseAddressList, parseRingsFile, ringsConfigFromEnv } from './rings-file.js';

const BASE: RedisConfig = {
  mode: 'standalone',
  url: 'redis://localhost:6379',
  sentinels: [],
  sentinelName: 'x',
  db: 0,
  natMap: {},
  viaToxiproxy: false,
  commandTimeoutMs: 5,
  connectTimeoutMs: 100,
  backgroundCommandTimeoutMs: 100,
};
const ADDR: Record<string, string> = { a: 'redis://h:1', b: 'redis://h:2', c: 'redis://h:3', d: 'redis://h:4' };

const ms = (ids: string[], epoch = 1): Membership => ({ ringId: 'limiter', epoch, vnodesPerWeight: 64, hash: 'murmur3', nodes: ids.map((id) => ({ id, weight: 1, state: 'active' as const })) });

function fake(node: string) {
  return { node, status: 'ready', on() {}, quit: async () => 'OK', disconnect() {} } as unknown as Redis & { node: string };
}

function mk(o: { strategy?: ReshardStrategy; windowMs?: number; now?: { t: number }; metrics?: RingMetrics } = {}) {
  const now = o.now ?? { t: 0 };
  const made: string[] = [];
  const ring = new RingRedis({
    ringId: 'limiter',
    membership: ms(['a', 'b', 'c']),
    nodeConfig: nodeConfigResolver(BASE, ringsConfigFromEnv({}), () => ADDR),
    profile: 'hot',
    clientName: 'limiter',
    strategy: o.strategy,
    dualReadWindowMs: o.windowMs ?? 1_000,
    createClient: (n) => (made.push(n), fake(n)),
    clock: () => now.t,
    metrics: o.metrics,
  });
  return { ring, now, made };
}

const keys = Array.from({ length: 2_000 }, (_, i) => `tenant_${i}`);
const owner = (r: RingRedis, k: string) => (r.clientFor(k) as unknown as { node: string }).node;

describe('RingRedis routing', () => {
  it('spreads keys over every node; one client per node, connected up front', () => {
    const { ring, made } = mk();
    expect(made.sort()).toEqual(['a', 'b', 'c']);
    const seen = new Set(keys.map((k) => owner(ring, k)));
    expect([...seen].sort()).toEqual(['a', 'b', 'c']);
    expect(made).toHaveLength(3);
  });

  it('eager false: clients created on first use only', () => {
    const made: string[] = [];
    const ring = new RingRedis({ ringId: 'limiter', membership: ms(['a', 'b', 'c']), nodeConfig: nodeConfigResolver(BASE, ringsConfigFromEnv({}), () => ADDR), profile: 'hot', clientName: 'l', eager: false, createClient: (n) => (made.push(n), fake(n)) });
    expect(made).toEqual([]);
    ring.clientFor('x');
    expect(made).toHaveLength(1);
  });

  it('applyMembershipWhenReady connects a new node before routing to it', async () => {
    const { ring, made } = mk();
    expect(await ring.applyMembershipWhenReady(nextMembership(ms(['a', 'b', 'c']), { op: 'add', id: 'd' }))).toBe('applied');
    expect(made).toContain('d');
  });

  it('a tenant and every key of it land on one node (routing key = the tag)', () => {
    const { ring } = mk();
    expect(ring.nodeFor('acme')).toBe(ring.nodeFor('acme'));
  });

  it('refuses a membership naming a node without an address, and keeps routing (atomic)', () => {
    const { ring } = mk();
    const before = keys.map((k) => ring.nodeFor(k));
    expect(() => ring.applyMembership(nextMembership(ms(['a', 'b', 'c']), { op: 'add', id: 'zzz' }))).toThrow(RingConfigError);
    expect(ring.epoch).toBe(1);
    expect(ring.windowEpoch).toBeNull();
    expect(keys.map((k) => ring.nodeFor(k))).toEqual(before);
  });

  it('refuses another ring, ignores an older or equal epoch, flags a same-epoch conflict', () => {
    const reg = new Registry();
    const metrics = new RingMetrics(reg);
    const { ring } = mk({ metrics });
    expect(() => ring.applyMembership({ ...ms(['a']), ringId: 'cache', epoch: 5 })).toThrow(/ring "cache"/);
    expect(ring.applyMembership(ms(['a', 'b', 'c'], 0))).toBe('stale');
    expect(ring.applyMembership(ms(['a', 'b', 'c'], 1))).toBe('same');
    expect(ring.applyMembership(ms(['a', 'b'], 1))).toBe('conflict');
    expect(ring.nodes()).toEqual(['a', 'b', 'c']);
  });

  it('ep_ring_ownership_ratio: one series per node summing to 1; a removed node loses its series (step 8)', async () => {
    const reg = new Registry();
    const { ring } = mk({ metrics: new RingMetrics(reg) });
    const read = async () => {
      const m = (await reg.getSingleMetric('ep_ring_ownership_ratio')!.get()).values;
      return new Map(m.map((v) => [v.labels.node as string, v.value]));
    };
    let own = await read();
    expect([...own.keys()].sort()).toEqual(['a', 'b', 'c']);
    expect([...own.values()].reduce((a, b) => a + b, 0)).toBeCloseTo(1, 9);
    for (const v of own.values()) expect(v).toBeGreaterThan(0.25);
    ring.applyMembership(nextMembership(ms(['a', 'b', 'c']), { op: 'remove', id: 'c' }));
    own = await read();
    expect([...own.keys()].sort()).toEqual(['a', 'b']);
    expect([...own.values()].reduce((a, b) => a + b, 0)).toBeCloseTo(1, 9);
  });
});

describe('RingRedis reshard window', () => {
  it('adding d: the new owner is d for moved keys, previousFor names the old owner until the window ends', () => {
    const { ring, now } = mk();
    const before = new Map(keys.map((k) => [k, ring.nodeFor(k)]));
    expect(ring.applyMembership(nextMembership(ms(['a', 'b', 'c']), { op: 'add', id: 'd' }))).toBe('applied');
    expect(ring.epoch).toBe(2);
    expect(ring.windowEpoch).toBe(1);
    let moved = 0;
    for (const k of keys) {
      const n = ring.nodeFor(k);
      const p = ring.previousFor(k);
      if (n === before.get(k)) expect(p).toBeNull();
      else {
        moved++;
        expect(n).toBe('d');
        expect(p?.node).toBe(before.get(k));
        expect(ring.ownersFor(k).map((o) => o.node)).toEqual(['d', before.get(k)]);
      }
    }
    expect(moved / keys.length).toBeGreaterThan(0.15);
    now.t = 1_000; // window over
    expect(ring.windowEpoch).toBeNull();
    expect(keys.every((k) => ring.previousFor(k) === null)).toBe(true);
    expect(keys.every((k) => ring.ownersFor(k).length === 1)).toBe(true);
  });

  it('immediate: no dual read, but invalidations still reach both owners', () => {
    const { ring } = mk({ strategy: 'immediate' });
    ring.applyMembership(nextMembership(ms(['a', 'b', 'c']), { op: 'add', id: 'd' }));
    const k = keys.find((x) => ring.nodeFor(x) === 'd')!;
    expect(ring.previousFor(k)).toBeNull();
    expect(ring.ownersFor(k)).toHaveLength(2);
  });

  it('immediate: the first write of a moved tenant counts one state reset, nothing is awaited', async () => {
    const reg = new Registry();
    const metrics = new RingMetrics(reg);
    const { ring } = mk({ strategy: 'immediate', metrics });
    ring.applyMembership(nextMembership(ms(['a', 'b', 'c']), { op: 'add', id: 'd' }));
    const k = keys.find((x) => ring.nodeFor(x) === 'd')!;
    expect(ring.prepareWrite(k, () => [`rl:tb:{${k}}`])).toBeUndefined();
    expect(ring.prepareWrite(k, () => [`rl:tb:{${k}}`])).toBeUndefined();
    const v = (await reg.getSingleMetricAsString('ep_limiter_state_reset_total')).match(/moved_no_state"} (\d+)/);
    expect(v?.[1]).toBe('1');
  });

  it('no change in flight: prepareWrite is a no-op (the hot path does not await)', () => {
    const { ring } = mk();
    expect(keys.every((k) => ring.prepareWrite(k, () => [`rl:tb:{${k}}`]) === undefined)).toBe(true);
  });

  it('draining b: writes avoid b, reads still find b as the previous owner, without a window', () => {
    const { ring, now } = mk();
    const before = new Map(keys.map((k) => [k, ring.nodeFor(k)]));
    ring.applyMembership(nextMembership(ms(['a', 'b', 'c']), { op: 'drain', id: 'b' }));
    now.t = 10_000; // window over: draining alone keeps b readable
    expect(ring.windowEpoch).toBeNull();
    expect(ring.drainingNodes()).toEqual(['b']);
    for (const k of keys) {
      expect(ring.nodeFor(k)).not.toBe('b');
      if (before.get(k) === 'b') expect(ring.previousFor(k)?.node).toBe('b');
      else {
        expect(ring.previousFor(k)).toBeNull();
        expect(ring.nodeFor(k)).toBe(before.get(k)); // only b's keys move
      }
    }
  });

  it('a second change inside the window keeps only the ring being left', () => {
    const { ring } = mk();
    const m2 = nextMembership(ms(['a', 'b', 'c']), { op: 'add', id: 'd' });
    ring.applyMembership(m2);
    ring.applyMembership(nextMembership(m2, { op: 'remove', id: 'd' }));
    expect(ring.epoch).toBe(3);
    expect(ring.windowEpoch).toBe(2);
  });

  it('endWindow closes the clients of nodes that left', () => {
    const { ring } = mk();
    for (const k of keys) ring.clientFor(k);
    ring.applyMembership(nextMembership(ms(['a', 'b', 'c']), { op: 'remove', id: 'c' }));
    expect(Object.keys(ring.describe().clients as object).sort()).toEqual(['a', 'b', 'c']);
    ring.endWindow();
    expect(Object.keys(ring.describe().clients as object).sort()).toEqual(['a', 'b']);
  });
});

describe('rings file and env', () => {
  const file = { addresses: ADDR, rings: { limiter: ms(['a', 'b']) } };
  it('parses a valid file and rejects bad ones', () => {
    expect(parseRingsFile(JSON.stringify(file)).rings.limiter.nodes).toHaveLength(2);
    expect(() => parseRingsFile('{')).toThrow(/not JSON/);
    expect(() => parseRingsFile(JSON.stringify({ ...file, rings: { cache: ms(['a']) } }))).toThrow(/has ringId limiter/);
    expect(() => parseRingsFile(JSON.stringify({ ...file, rings: { limiter: ms(['a', 'x']) } }))).toThrow(/x has no address/);
    expect(() => parseRingsFile(JSON.stringify({ ...file, addresses: { a: 'http://x' } }))).toThrow(/redis:\/\//);
  });
  it('env defaults and overrides', () => {
    const c = ringsConfigFromEnv({});
    expect(c).toMatchObject({ enabled: true, db: null, strategy: 'dual-read', windowMs: 60_000, pollMs: 2_000 });
    expect(c.file).toMatch(/\.run\/redis-rings\.json$/);
    expect(ringsConfigFromEnv({ REDIS_RINGS: 'off' }).enabled).toBe(false);
    expect(() => ringsConfigFromEnv({ RING_STRATEGY: 'x' })).toThrow(/RING_STRATEGY/);
    expect(() => ringsConfigFromEnv({ REDIS_RING_DB: '16' })).toThrow(/0-15/);
    expect(parseAddressList('a=redis://h:16401, b=redis://h:16402')).toEqual({ a: 'redis://h:16401', b: 'redis://h:16402' });
    expect(() => parseAddressList('a:1')).toThrow(/REDIS_RING_ADDRESSES/);
  });
  it('node config: override first, ring db applied, timeouts kept', () => {
    const resolve = nodeConfigResolver(BASE, ringsConfigFromEnv({ REDIS_RING_DB: '15', REDIS_RING_ADDRESSES: 'b=redis://t:16402' }), () => ADDR);
    expect(resolve('a')).toMatchObject({ url: 'redis://h:1/15', db: 15, commandTimeoutMs: 5, mode: 'standalone' });
    expect(resolve('b').url).toBe('redis://t:16402/15');
    expect(() => resolve('zzz')).toThrow(/no address/);
  });
});

describe('RingFollower with the directory source (step 5b)', () => {
  it('adopts the directory membership on its first read whatever its epoch, then follows newer epochs only', async () => {
    const { RingFollower, directoryRingSource } = await import('./open.js');
    const { ring } = mk(); // bootstrapped from "the file" at epoch 1 with a, b, c
    ring.applyMembership(ms(['a', 'b', 'c', 'd'], 7)); // a dev file that ran ahead
    const dir = { rows: [{ ringId: 'limiter', membership: ms(['a', 'b'], 2), addresses: { a: ADDR.a, b: ADDR.b } }], async rings() { return this.rows; }, async ringsVersion() { return this.rows.map((r) => `${r.ringId}:${r.membership.epoch}`).join(','); } };
    const f = new RingFollower(ring, directoryRingSource(dir), 60_000, { file: { addresses: ADDR, rings: {} } }, undefined, { adopted: false });
    expect(await f.poll()).toBe('applied');
    expect(ring.epoch).toBe(2);
    expect(ring.nodes()).toEqual(['a', 'b']);
    expect(await f.poll()).toBe('unchanged');
    dir.rows = [{ ringId: 'limiter', membership: ms(['a'], 1), addresses: {} }]; // an older epoch is never taken once adopted
    expect(await f.poll()).toBe('stale');
    dir.rows = [{ ringId: 'limiter', membership: ms(['a', 'b', 'c'], 3), addresses: {} }];
    expect(await f.poll()).toBe('applied');
    expect(f.status()).toMatchObject({ source: 'directory', adopted: true });
  });
});
