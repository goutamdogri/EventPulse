import { EmptyRingError, HashRing } from './ring.js';

/** A hash that maps labels to fixed points, so the tests control the circle exactly. */
const table = (m: Record<string, number>) => (k: string) => {
  if (!(k in m)) throw new Error(`no hash for ${k}`);
  return m[k];
};

describe('HashRing', () => {
  it('an empty ring throws EmptyRingError on lookup', () => {
    expect(() => new HashRing().lookup('x')).toThrow(EmptyRingError);
  });

  it('one node owns everything', () => {
    const r = new HashRing({ vnodesPerWeight: 4 });
    r.add({ id: 'a' });
    for (const k of ['x', 'y', 'tenant-1', '']) expect(r.lookup(k)).toBe('a');
    expect(r.ownership().get('a')).toBeCloseTo(1, 12);
  });

  it('a key goes to the first point at or after its hash; past the last point it wraps to the first', () => {
    const r = new HashRing({ vnodesPerWeight: 1, hash: table({ 'a#0': 100, 'b#0': 200, k50: 50, k100: 100, k150: 150, k200: 200, k250: 250, kmax: 0xffffffff }) });
    r.add({ id: 'a' });
    r.add({ id: 'b' });
    expect(r.lookup('k50')).toBe('a');
    expect(r.lookup('k100')).toBe('a'); // exactly on a point: that point
    expect(r.lookup('k150')).toBe('b');
    expect(r.lookup('k200')).toBe('b');
    expect(r.lookup('k250')).toBe('a'); // wraps
    expect(r.lookup('kmax')).toBe('a');
  });

  it('two points with the same hash: the smaller node id owns it, whatever the add order', () => {
    const h = table({ 'b#0': 100, 'a#0': 100, k: 50 });
    const r1 = new HashRing({ vnodesPerWeight: 1, hash: h });
    r1.add({ id: 'b' });
    r1.add({ id: 'a' });
    const r2 = new HashRing({ vnodesPerWeight: 1, hash: h });
    r2.add({ id: 'a' });
    r2.add({ id: 'b' });
    expect(r1.lookup('k')).toBe('a');
    expect(r2.lookup('k')).toBe('a');
  });

  it('add order does not change any lookup', () => {
    const ids = ['shard-3', 'shard-1', 'shard-2', 'redis-rl-4'];
    const r1 = new HashRing();
    for (const id of ids) r1.add({ id });
    const r2 = new HashRing();
    for (const id of [...ids].reverse()) r2.add({ id });
    for (let i = 0; i < 5000; i++) expect(r1.lookup(`t_${i}`)).toBe(r2.lookup(`t_${i}`));
  });

  it('duplicate add throws; remove of an unknown id is a no-op returning false', () => {
    const r = new HashRing();
    r.add({ id: 'a' });
    expect(() => r.add({ id: 'a' })).toThrow(/already/);
    expect(r.remove('zzz')).toBe(false);
    expect(r.size).toBe(1);
    expect(r.remove('a')).toBe(true);
    expect(r.size).toBe(0);
    expect(r.points).toBe(0);
  });

  it('weights: points = round(vnodesPerWeight x weight), at least 1; zero, negative, NaN, Infinity refused', () => {
    const r = new HashRing({ vnodesPerWeight: 100 });
    r.add({ id: 'a' });
    r.add({ id: 'b', weight: 2.5 });
    r.add({ id: 'c', weight: 0.001 });
    expect(Object.fromEntries(r.owners())).toEqual({ a: 100, b: 250, c: 1 });
    expect(r.points).toBe(351);
    for (const w of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) expect(() => r.add({ id: `x${w}`, weight: w })).toThrow(RangeError);
    expect(() => r.add({ id: '' })).toThrow(TypeError);
    expect(() => new HashRing({ vnodesPerWeight: 0 })).toThrow(RangeError);
  });

  it('ownership sums to 1 and follows the weights roughly', () => {
    const r = new HashRing();
    r.add({ id: 'a' });
    r.add({ id: 'b' });
    r.add({ id: 'c', weight: 2 });
    const o = r.ownership();
    expect([...o.values()].reduce((s, x) => s + x, 0)).toBeCloseTo(1, 9);
    expect(o.get('c')!).toBeGreaterThan(o.get('a')! * 1.5);
  });

  it('clone has the same lookups and is independent', () => {
    const r = new HashRing();
    r.add({ id: 'a' });
    r.add({ id: 'b' });
    const c = r.clone();
    c.add({ id: 'c' });
    expect(r.size).toBe(2);
    for (let i = 0; i < 1000; i++) {
      const k = `k${i}`;
      if (c.lookup(k) !== 'c') expect(c.lookup(k)).toBe(r.lookup(k));
    }
  });
});
