// S6-F7 (step 7a): the producer's hot list (refresh by event / poll, stale events ignored, cache kept while the
// directory is down).
import { Registry } from '@prometheus-io/client';
import { HotList, isSaltBuckets } from './hot-tenants.js';
import { DirectoryUnavailableError } from './types.js';

function fakeDirectory() {
  const d = {
    epoch: 10,
    tenants: [] as { tenant_id: string; buckets: number }[],
    down: false,
    loads: 0,
    async q() {
      if (d.down) throw new DirectoryUnavailableError('down');
      d.loads++;
      return [{ map_epoch: d.epoch, tenants: d.tenants.map((t) => ({ ...t, source: 'manual', since: new Date().toISOString(), epoch: d.epoch, reason: {} })) }];
    },
    async epochRead() {
      if (d.down) throw new DirectoryUnavailableError('down');
      return d.epoch;
    },
  };
  return { d, store: { q: d.q, epoch: d.epochRead } as any };
}

describe('HotList', () => {
  it('loads the list at start; bucketsFor is 0 for a tenant not in it', async () => {
    const { d, store } = fakeDirectory();
    d.tenants = [{ tenant_id: 'hot', buckets: 8 }];
    const l = await new HotList({ directory: store, service: 'test', pollMs: 0, registry: new Registry() }).start();
    expect(l.bucketsFor('hot')).toBe(8);
    expect(l.bucketsFor('cold')).toBe(0);
    expect(l.epoch()).toBe(10);
  });

  it('an event with a newer epoch reloads; a stale one (<= local) is ignored', async () => {
    const { d, store } = fakeDirectory();
    const l = await new HotList({ directory: store, service: 'test', pollMs: 0 }).start();
    const loads = d.loads;
    expect(await l.onEvent(10)).toBe(false);
    expect(await l.onEvent(9)).toBe(false);
    expect(d.loads).toBe(loads);
    d.epoch = 11;
    d.tenants = [{ tenant_id: 'hot', buckets: 4 }];
    expect(await l.onEvent(11)).toBe(true);
    expect(l.bucketsFor('hot')).toBe(4);
  });

  it('the poll reloads only when the directory epoch moved (a lost event converges)', async () => {
    const { d, store } = fakeDirectory();
    const l = await new HotList({ directory: store, service: 'test', pollMs: 0 }).start();
    const loads = d.loads;
    await l.poll();
    expect(d.loads).toBe(loads);
    d.epoch = 12;
    d.tenants = [{ tenant_id: 'hot', buckets: 16 }];
    await l.poll();
    expect(l.bucketsFor('hot')).toBe(16);
    d.epoch = 13;
    d.tenants = []; // unsalted
    await l.poll();
    expect(l.bucketsFor('hot')).toBe(0);
  });

  it('directory down: keeps salting with the cached list; never loaded = nothing salted', async () => {
    const { d, store } = fakeDirectory();
    d.tenants = [{ tenant_id: 'hot', buckets: 8 }];
    const l = await new HotList({ directory: store, service: 'test', pollMs: 0 }).start();
    d.down = true;
    await l.poll();
    await expect(l.refresh()).rejects.toThrow('down');
    expect(l.bucketsFor('hot')).toBe(8);
    expect(l.describe().last_error).toMatch(/down/);

    const cold = fakeDirectory();
    cold.d.down = true;
    const l2 = await new HotList({ directory: cold.store, service: 'test2', pollMs: 0 }).start();
    expect(l2.bucketsFor('hot')).toBe(0);
    expect(l2.epoch()).toBe(-1);
  });

  it('K is one of 1, 2, 4, 8, 16, 32', () => {
    for (const k of [1, 2, 4, 8, 16, 32]) expect(isSaltBuckets(k)).toBe(true);
    for (const k of [0, 3, 64, '8', 8.5]) expect(isSaltBuckets(k)).toBe(false);
  });
});
