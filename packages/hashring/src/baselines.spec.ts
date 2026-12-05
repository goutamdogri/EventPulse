import { ModuloRouter, RendezvousRouter } from './baselines.js';
import { diff } from './diff.js';
import { charSum, fnv1a32 } from './hash/weak.js';
import { HashRing } from './ring.js';

const keys = Array.from({ length: 20_000 }, (_, i) => `t_${String(i).padStart(6, '0')}`);

describe('baselines and diff', () => {
  it('modulo: 3 -> 4 nodes moves about 3/4 of the keys; the ring about 1/4, only to the new node', () => {
    const mod = diff(new ModuloRouter(['a', 'b', 'c']), new ModuloRouter(['a', 'b', 'c', 'd']), keys);
    expect(mod.fraction).toBeGreaterThan(0.7);
    const r3 = new HashRing();
    for (const id of ['a', 'b', 'c']) r3.add({ id });
    const r4 = r3.clone();
    r4.add({ id: 'd' });
    const ring = diff(r3, r4, keys);
    expect(ring.fraction).toBeGreaterThan(0.18);
    expect(ring.fraction).toBeLessThan(0.32);
    expect([...ring.movedTo.keys()]).toEqual(['d']);
    expect([...mod.movedTo.keys()].length).toBeGreaterThan(1); // modulo shuffles between the old nodes too
    expect(ring.total).toBe(keys.length);
    expect([...ring.byFromTo.values()].reduce((s, x) => s + x, 0)).toBe(ring.moved);
  });

  it('rendezvous: deterministic, ~1/(N+1) moved only to the new node, weights respected', () => {
    const r3 = new RendezvousRouter([{ id: 'a' }, { id: 'b' }, { id: 'c' }]);
    const r4 = new RendezvousRouter([{ id: 'a' }, { id: 'b' }, { id: 'c' }, { id: 'd' }]);
    const d = diff(r3, r4, keys);
    expect(d.fraction).toBeGreaterThan(0.2);
    expect(d.fraction).toBeLessThan(0.3);
    expect([...d.movedTo.keys()]).toEqual(['d']);
    const w = new RendezvousRouter([{ id: 'a' }, { id: 'big', weight: 2 }]);
    const big = keys.filter((k) => w.lookup(k) === 'big').length / keys.length;
    expect(big).toBeGreaterThan(0.6);
    expect(big).toBeLessThan(0.72);
  });

  it('weak hashes: unsigned 32-bit; char-sum collides on anagrams, FNV-1a matches its reference values', () => {
    expect(charSum('abc')).toBe(charSum('cba'));
    expect(fnv1a32('')).toBe(0x811c9dc5);
    expect(fnv1a32('a')).toBe(0xe40c292c);
    expect(fnv1a32('foobar')).toBe(0xbf9cf968);
  });

  it('empty routers are refused', () => {
    expect(() => new ModuloRouter([])).toThrow();
    expect(() => new RendezvousRouter([])).toThrow();
  });
});
