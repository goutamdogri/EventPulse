import { Registry } from '@prometheus-io/client';
import type { DirectoryStore } from './directory.js';
import { ShardRouter } from './router.js';
import { DirectoryUnavailableError, NotPlacedError } from './types.js';
import type { Override, Placement, RawMap, ShardInfo } from './types.js';

const shard = (id: string, state: ShardInfo['state'] = 'active', weight = 1): ShardInfo => ({ shardId: id, dsnTxn: `postgres://h:6432/${id}`, dsnSession: `postgres://h:6432/${id}_session`, dsnReplica: null, weight, state });

/** An in-memory directory with the DirectoryStore methods the router uses. */
class FakeDirectory {
  down = false;
  loads = 0;
  map: RawMap = { epoch: 10, shards: [shard('s1'), shard('s2'), shard('s3'), shard('s4', 'spare')], placements: [], overrides: [] };
  private check() {
    if (this.down) throw new DirectoryUnavailableError('directory unavailable: connect ECONNREFUSED');
  }
  async loadMap() {
    this.check();
    this.loads++;
    return structuredClone(this.map);
  }
  async epoch() {
    this.check();
    return this.map.epoch;
  }
  async tenant(t: string) {
    this.check();
    return { epoch: this.map.epoch, placement: this.map.placements.find((p) => p.tenantId === t) ?? null, override: this.map.overrides.find((o) => o.tenantId === t) ?? null };
  }
  async placeTenant(t: string, shardId: string) {
    this.check();
    const have = this.map.placements.find((p) => p.tenantId === t);
    if (have) return { placement: have, created: false, epoch: null };
    this.map.epoch++;
    const p: Placement = { tenantId: t, shardId, epoch: this.map.epoch, status: 'active' };
    this.map.placements.push(p);
    return { placement: p, created: true, epoch: this.map.epoch };
  }
  place(t: string, s: string) {
    this.map.placements.push({ tenantId: t, shardId: s, epoch: this.map.epoch, status: 'active' });
  }
  pin(t: string, s: string) {
    const o: Override = { tenantId: t, shardId: s, reason: 'big', createdBy: 'op' };
    this.map.overrides.push(o);
  }
}

async function mk(d = new FakeDirectory(), clock = { t: 1_000_000 }) {
  const r = new ShardRouter({ directory: d as unknown as DirectoryStore, service: 'test', pollMs: 0, registry: new Registry(), clock: () => clock.t });
  await r.start();
  return { r, d, clock };
}

describe('ShardRouter: routing', () => {
  it('shardFor = the placement; an override never redirects traffic; targetShardFor = override > placement > ring', async () => {
    const d = new FakeDirectory();
    d.place('placed', 's2');
    d.place('pinned-elsewhere', 's2');
    d.pin('pinned-elsewhere', 's3');
    d.pin('pinned-new', 's1');
    const { r } = await mk(d);
    expect(r.shardFor('placed').shardId).toBe('s2');
    expect(r.shardFor('pinned-elsewhere').shardId).toBe('s2'); // data is on s2 until a migration moves it
    expect(r.targetShardFor('pinned-elsewhere').shardId).toBe('s3');
    expect(r.targetShardFor('pinned-new').shardId).toBe('s1');
    expect(() => r.shardFor('pinned-new')).toThrow(NotPlacedError);
    expect(['s1', 's2', 's3']).toContain(r.targetShardFor('brand-new').shardId); // the ring, never the spare
  });

  it('step 8 metrics: tenants per non-retired shard (0 when empty), a 0 route series for every routable shard', async () => {
    const d = new FakeDirectory();
    d.map.shards.push(shard('s9', 'retired'));
    d.place('a', 's1');
    d.place('b', 's1');
    d.place('c', 's2');
    const registry = new Registry();
    const r = new ShardRouter({ directory: d as unknown as DirectoryStore, service: 'svc', pollMs: 0, registry });
    await r.start();
    expect(r.tenantsPerShard()).toEqual([
      { shard: 's1', state: 'active', tenants: 2 },
      { shard: 's2', state: 'active', tenants: 1 },
      { shard: 's3', state: 'active', tenants: 0 },
      { shard: 's4', state: 'spare', tenants: 0 },
    ]);
    const text = await registry.metrics();
    expect(text).toContain('ep_shard_tenants{service="svc",shard="s1",state="active"} 2');
    expect(text).toContain('ep_shard_tenants{service="svc",shard="s3",state="active"} 0');
    expect(text).not.toContain('shard="s9"');
    expect(text).toContain('ep_shard_route_total{shard="s3",kind="txn"} 0');
    expect(text).not.toContain('ep_shard_route_total{shard="s4"'); // a spare takes no traffic
  });

  it('the ring covers active shards only, by weight', async () => {
    const d = new FakeDirectory();
    d.map.shards = [shard('s1', 'active', 1), shard('s2', 'active', 2), shard('s3', 'draining'), shard('s4', 'spare')];
    const { r } = await mk(d);
    const n = new Map<string, number>();
    for (let i = 0; i < 30_000; i++) {
      const s = r.targetShardFor(`t${i}`).shardId;
      n.set(s, (n.get(s) ?? 0) + 1);
    }
    expect([...n.keys()].sort()).toEqual(['s1', 's2']);
    expect(n.get('s2')! / 30_000).toBeGreaterThan(0.6); // 2/3 expected
    expect(n.get('s2')! / 30_000).toBeLessThan(0.73);
  });

  it('a cache miss reads one tenant from the directory and caches it', async () => {
    const { r, d } = await mk();
    d.place('late', 's3'); // placed after the router's load
    expect(() => r.shardFor('late')).toThrow(NotPlacedError);
    expect((await r.resolve('late')).shardId).toBe('s3');
    expect(r.shardFor('late').shardId).toBe('s3');
    await expect(r.resolve('nobody')).rejects.toBeInstanceOf(NotPlacedError);
  });
});

describe('ShardRouter: refresh', () => {
  it('an event with a newer epoch reloads; a stale or equal one is ignored', async () => {
    const { r, d } = await mk();
    expect(r.epoch()).toBe(10);
    expect(await r.onEvent(10)).toBe(false);
    expect(await r.onEvent(7)).toBe(false);
    expect(d.loads).toBe(1);
    d.map.epoch = 12;
    d.place('x', 's1');
    expect(await r.onEvent(12)).toBe(true);
    expect(r.epoch()).toBe(12);
    expect(r.shardFor('x').shardId).toBe('s1');
  });

  it('the poll reloads only when the directory epoch moved (a lost event converges)', async () => {
    const { r, d } = await mk();
    await r.poll();
    expect(d.loads).toBe(1);
    d.map.epoch = 11;
    await r.poll();
    expect(d.loads).toBe(2);
    expect(r.epoch()).toBe(11);
  });

  it('a map older than the one held is never taken', async () => {
    const { r, d } = await mk();
    d.map.epoch = 3;
    await r.refresh('manual');
    expect(r.epoch()).toBe(10);
  });
});

describe('ShardRouter: directory down', () => {
  it('keeps routing placed tenants from cache; misses and new placements fail with directory_unavailable; age grows', async () => {
    const d = new FakeDirectory();
    d.place('a', 's2');
    const { r, clock } = await mk(d);
    d.down = true;
    clock.t += 30_000;
    await r.poll();
    await expect(r.onEvent(99)).rejects.toBeInstanceOf(DirectoryUnavailableError);
    expect(r.shardFor('a').shardId).toBe('s2');
    await expect(r.resolve('unknown')).rejects.toBeInstanceOf(DirectoryUnavailableError);
    await expect(r.placeNewTenant('new')).rejects.toBeInstanceOf(DirectoryUnavailableError);
    expect(r.ageSeconds()).toBe(30);
    d.down = false;
    await r.poll();
    expect(r.ageSeconds()).toBe(0);
  });

  it('started while the directory is down: not loaded (503), the poll loads it later', async () => {
    const d = new FakeDirectory();
    d.down = true;
    const { r } = await mk(d);
    expect(r.loaded).toBe(false);
    expect(() => r.shardFor('a')).toThrow(DirectoryUnavailableError);
    d.down = false;
    await r.poll();
    expect(r.loaded).toBe(true);
  });
});

describe('ShardRouter: placing new tenants', () => {
  it('idempotent: the second call returns the first placement; an override wins over the ring', async () => {
    const d = new FakeDirectory();
    d.pin('big', 's3');
    const { r } = await mk(d);
    const a = await r.placeNewTenant('t1');
    const b = await r.placeNewTenant('t1');
    expect(a.created).toBe(true);
    expect(b).toEqual({ shard: a.shard, created: false });
    expect((await r.placeNewTenant('big')).shard.shardId).toBe('s3');
  });

  it('two routers placing the same tenant agree (the directory keeps the first)', async () => {
    const d = new FakeDirectory();
    const [x, y] = [(await mk(d)).r, (await mk(d)).r];
    const [a, b] = await Promise.all([x.placeNewTenant('race'), y.placeNewTenant('race')]);
    expect(a.shard.shardId).toBe(b.shard.shardId);
    expect(d.map.placements.filter((p) => p.tenantId === 'race')).toHaveLength(1);
  });
});

describe('ShardRouter: fences (step 6b)', () => {
  const fenced = (code: string) => Object.assign(new Error(code === 'EP001' ? 'tenant_moved' : 'tenant_frozen'), { code });

  it('EP001 moved: the placement is re-read, the unit runs again once on the new shard', async () => {
    const d = new FakeDirectory();
    d.place('t', 's2');
    const { r } = await mk(d);
    expect(r.shardFor('t').shardId).toBe('s2');
    d.map.placements = [{ tenantId: 't', shardId: 's3', epoch: 11, status: 'active' }]; // the migrator flipped it
    d.map.epoch = 11;
    const seen: string[] = [];
    const out = await r.retryFenced('t', async (_p, s) => {
      seen.push(s.shardId);
      if (s.shardId === 's2') throw fenced('EP001');
      return 'ok';
    });
    expect(out).toBe('ok');
    expect(seen).toEqual(['s2', 's3']);
    await r.stop();
  });

  it('EP001 twice: thrown (the map does not know where the tenant is)', async () => {
    const d = new FakeDirectory();
    d.place('t', 's2');
    const { r } = await mk(d);
    let n = 0;
    await expect(r.retryFenced('t', async () => {
      n++;
      throw fenced('EP001');
    })).rejects.toMatchObject({ code: 'EP001' });
    expect(n).toBe(2);
    await r.stop();
  });

  it('EP002 frozen: waited out and retried; past FREEZE_RETRY_MS thrown', async () => {
    const d = new FakeDirectory();
    d.place('t', 's2');
    const clock = { t: 1_000_000 };
    const { r } = await mk(d, clock);
    let n = 0;
    expect(await r.retryFenced('t', async () => (++n < 3 ? Promise.reject(fenced('EP002')) : 'written'))).toBe('written');
    expect(n).toBe(3);
    await expect(r.retryFenced('t', async () => {
      clock.t += 6_000; // the freeze outlasts the retry budget (5 s default)
      throw fenced('EP002');
    })).rejects.toMatchObject({ code: 'EP002' });
    await expect(r.retryFenced('t', async () => {
      throw Object.assign(new Error('boom'), { code: '23505' });
    })).rejects.toMatchObject({ code: '23505' }); // not a fence: not retried
    await r.stop();
  });
});
