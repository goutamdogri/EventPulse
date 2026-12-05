// Stage 6 (step 4a, S6-F4): the hash ring's properties.
//
// Structural properties (must hold for EVERY membership): fast-check generates random rings (node ids, weights, add
// order) and random keys; a single counterexample fails the test.
//   - determinism: the same membership in any add order -> the same owner for every key
//   - add X: every key that changes owner moves TO X
//   - remove X: every key that changes owner moved FROM X
//   - add X then remove X: every key back where it was
//
// Statistical properties (a matter of degree): measured over 1M tenant-like keys with fixed node names, so the result
// is exact and repeatable, against the tolerances measured at the default 256 vnodes (docs/hashring.md):
//   - adding one node to N moves 1/(N+1) of the keys, within 0.03
//   - balance: max node load / average < 1.2 for N = 2..10
//   - weights: a weight-2 node among N-1 weight-1 nodes gets 2/(N+1) of the keys, within 0.03
// plus a randomized version of the moved fraction (random node names) with a wider tolerance.

import fc from 'fast-check';
import { DEFAULT_VNODES_PER_WEIGHT, HashRing, murmur3 } from '@eventpulse/hashring';

const nodeId = fc.stringMatching(/^[a-z][a-z0-9-]{0,11}$/);
const weight = fc.oneof(fc.constant(1), fc.double({ min: 0.25, max: 4, noNaN: true }));
const members = (min: number, max: number) => fc.uniqueArray(fc.record({ id: nodeId, weight }), { minLength: min, maxLength: max, selector: (n) => n.id });
const keys = fc.array(fc.string({ maxLength: 24 }), { minLength: 50, maxLength: 400 });

/** Rings in tests use fewer vnodes where only structure matters: faster, and the properties hold for any count. */
function ring(ms: { id: string; weight: number }[], vnodesPerWeight = 32): HashRing {
  const r = new HashRing({ vnodesPerWeight });
  for (const m of ms) r.add(m);
  return r;
}

describe('hash ring: structural properties (fast-check)', () => {
  it('determinism: any add order gives the same owner for every key', () => {
    fc.assert(
      fc.property(members(1, 12), keys, fc.infiniteStream(fc.nat()), (ms, ks, rnd) => {
        const shuffled = [...ms].sort(() => (rnd.next().value % 3) - 1);
        const a = ring(ms);
        const b = ring(shuffled);
        return ks.every((k) => a.lookup(k) === b.lookup(k));
      }),
      { numRuns: 200 },
    );
  });

  it('adding X: every key that changes owner moves TO X', () => {
    fc.assert(
      fc.property(members(1, 10), fc.record({ id: nodeId, weight }), keys, (ms, x, ks) => {
        fc.pre(!ms.some((m) => m.id === x.id));
        const r = ring(ms);
        const before = ks.map((k) => r.lookup(k));
        r.add(x);
        return ks.every((k, i) => r.lookup(k) === before[i] || r.lookup(k) === x.id);
      }),
      { numRuns: 300 },
    );
  });

  it('removing X: every key that changes owner moved FROM X', () => {
    fc.assert(
      fc.property(members(2, 10), fc.nat(), keys, (ms, pick, ks) => {
        const r = ring(ms);
        const x = ms[pick % ms.length].id;
        const before = ks.map((k) => r.lookup(k));
        r.remove(x);
        return ks.every((k, i) => r.lookup(k) === before[i] || before[i] === x);
      }),
      { numRuns: 300 },
    );
  });

  it('adding X then removing X: every key is back where it was', () => {
    fc.assert(
      fc.property(members(1, 10), fc.record({ id: nodeId, weight }), keys, (ms, x, ks) => {
        fc.pre(!ms.some((m) => m.id === x.id));
        const r = ring(ms);
        const before = ks.map((k) => r.lookup(k));
        r.add(x);
        r.remove(x.id);
        return ks.every((k, i) => r.lookup(k) === before[i]);
      }),
      { numRuns: 200 },
    );
  });
});

describe('hash ring: movement, balance and weights over 1M keys (default vnodes)', () => {
  const K = 1_000_000;
  const hashes = new Uint32Array(K);
  beforeAll(() => {
    for (let i = 0; i < K; i++) hashes[i] = murmur3(`t_${String(i).padStart(7, '0')}`);
  });
  const nodes = (n: number) => Array.from({ length: n }, (_, i) => ({ id: `node-${i}`, weight: 1 }));

  it(`uses the default vnode count (${DEFAULT_VNODES_PER_WEIGHT})`, () => {
    expect(new HashRing().vnodesPerWeight).toBe(DEFAULT_VNODES_PER_WEIGHT);
  });

  it.each([2, 3, 4, 5, 6, 7, 8, 9, 10])('N = %i: adding one node moves 1/(N+1) of the keys (+- 0.03), only to the new node; balance max/avg < 1.2', (n) => {
    const r = ring(nodes(n), DEFAULT_VNODES_PER_WEIGHT);
    const before: string[] = new Array(K);
    const load = new Map<string, number>();
    for (let i = 0; i < K; i++) {
      const o = r.lookupHash(hashes[i]);
      before[i] = o;
      load.set(o, (load.get(o) ?? 0) + 1);
    }
    expect(Math.max(...load.values()) / (K / n)).toBeLessThan(1.2);
    r.add({ id: `node-${n}` });
    let moved = 0;
    let wrong = 0;
    for (let i = 0; i < K; i++) {
      const o = r.lookupHash(hashes[i]);
      if (o !== before[i]) {
        moved++;
        if (o !== `node-${n}`) wrong++;
      }
    }
    expect(wrong).toBe(0);
    expect(Math.abs(moved / K - 1 / (n + 1))).toBeLessThan(0.03);
  });

  it.each([2, 3, 4, 6, 9])('N = %i: a weight-2 node gets 2/(N+1) of the keys (+- 0.03)', (n) => {
    const ms = nodes(n - 1);
    const r = ring([...ms, { id: 'big', weight: 2 }], DEFAULT_VNODES_PER_WEIGHT);
    let big = 0;
    for (let i = 0; i < K; i++) if (r.lookupHash(hashes[i]) === 'big') big++;
    expect(Math.abs(big / K - 2 / (n + 1))).toBeLessThan(0.03);
  });

  it('randomized node names: the moved fraction stays near 1/(N+1) (+- 0.06, 100k keys)', () => {
    const sample = hashes.subarray(0, 100_000);
    fc.assert(
      fc.property(fc.uniqueArray(nodeId, { minLength: 3, maxLength: 11 }), (ids) => {
        const [x, ...rest] = ids;
        const r = ring(rest.map((id) => ({ id, weight: 1 })), DEFAULT_VNODES_PER_WEIGHT);
        const before = Array.from(sample, (h) => r.lookupHash(h));
        r.add({ id: x });
        let moved = 0;
        sample.forEach((h, i) => {
          if (r.lookupHash(h) !== before[i]) moved++;
        });
        return Math.abs(moved / sample.length - 1 / (rest.length + 1)) < 0.06;
      }),
      { numRuns: 40 },
    );
  });
});
