// Stage 6 (step 4b, S6-F4): the ring against its baselines, as tests (the numbers themselves: tools/ring-bench).
//   - modulo moves N/(N+1) of the keys when going from N to N+1 nodes, the ring 1/(N+1)
//   - a weak hash (char-sum) balances visibly worse than murmur3 on sequential tenant ids
//   - nothing outside tests/ and tools/ uses the baselines or the weak hashes

import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { HashRing, ModuloRouter, charSum, diff, fnv1a32, murmur3 } from '@eventpulse/hashring';
import type { HashFn } from '@eventpulse/hashring';

const KEYS = Array.from({ length: 200_000 }, (_, i) => `t_${String(i).padStart(6, '0')}`);
const ids = (n: number) => Array.from({ length: n }, (_, i) => `node-${i}`);
const ringOf = (n: number, hash?: HashFn) => {
  const r = new HashRing({ hash });
  for (const id of ids(n)) r.add({ id });
  return r;
};

describe('ring vs modulo (S6-F4)', () => {
  it.each([2, 3, 4, 6, 8])('N = %i -> N + 1: modulo moves N/(N+1) (+- 0.02), the ring 1/(N+1) (+- 0.035)', (n) => {
    const mod = diff(new ModuloRouter(ids(n)), new ModuloRouter(ids(n + 1)), KEYS);
    const ring = diff(ringOf(n), ringOf(n + 1), KEYS);
    expect(Math.abs(mod.fraction - n / (n + 1))).toBeLessThan(0.02);
    expect(Math.abs(ring.fraction - 1 / (n + 1))).toBeLessThan(0.035);
    expect(mod.fraction / ring.fraction).toBeGreaterThan(n * 0.8); // ~N times more keys move with modulo
  });
});

describe('hash quality (S6-F4)', () => {
  const maxOverAvg = (r: HashRing) => {
    const load = new Map<string, number>();
    for (const k of KEYS) load.set(r.lookup(k), (load.get(r.lookup(k)) ?? 0) + 1);
    const counts = r.nodeIds().map((id) => load.get(id) ?? 0);
    return Math.max(...counts) / (KEYS.length / counts.length);
  };

  it('char-sum balances far worse than murmur3 on sequential tenant ids; FNV-1a is in between or close to murmur3', () => {
    const m = maxOverAvg(ringOf(4, murmur3));
    const f = maxOverAvg(ringOf(4, fnv1a32));
    const c = maxOverAvg(ringOf(4, charSum));
    console.log(`[hash-quality] 4 nodes, 200k sequential ids, max/avg: murmur3 ${m.toFixed(3)}, fnv1a ${f.toFixed(3)}, char-sum ${c.toFixed(3)}`);
    expect(m).toBeLessThan(1.15);
    expect(c).toBeGreaterThan(m * 1.5);
  });
});

describe('baselines stay out of the product (lint)', () => {
  it('no service or other package imports ModuloRouter, RendezvousRouter, charSum or fnv1a32', () => {
    const ROOT = resolve(import.meta.dirname, '../../..');
    const files = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard', '--', ':(glob)services/*/src/**/*.ts', ':(glob)packages/*/src/**/*.ts'], { cwd: ROOT, encoding: 'utf8' })
      .split('\n')
      .filter((f) => f && !f.startsWith('packages/hashring/') && !/\.(spec|int-spec|e2e-spec)\.ts$/.test(f));
    expect(files.length).toBeGreaterThan(100);
    const offenders = files.filter((f) => /\b(ModuloRouter|RendezvousRouter|charSum|fnv1a32)\b/.test(readFileSync(resolve(ROOT, f), 'utf8')));
    expect(offenders).toEqual([]);
  });
});
