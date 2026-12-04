// tools/ring-bench (Stage 6, step 4b, S6-F4): the hash ring measured against modulo and rendezvous hashing, across
// vnode counts, weights and hash functions. The inputs of experiments S5 / S6 and of docs/hashring.md.
//
//   node src/cli.ts all [--keys 1000000] [--out docs/generated/ring-bench.json]   every section, JSON + markdown
//   node src/cli.ts movement | vnode-sweep | weights | hash-quality [--keys N]   one section, markdown to stdout
//   node src/cli.ts all --smoke                                                  10 000 keys, nothing written (CI)
//
// Keys are deterministic: sequential tenant ids (t_0000001, ...) and UUID-like ids from a seeded generator, so two
// runs measure the same thing. Realism: one process on one machine; lookup times are relative, not capacity.

import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DEFAULT_VNODES_PER_WEIGHT, HashRing, ModuloRouter, RendezvousRouter, charSum, diff, fnv1a32, murmur3 } from '@eventpulse/hashring';
import type { HashFn, Router } from '@eventpulse/hashring';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '../../..');
const CAVEAT = 'One process on one machine (shared with Postgres, Redis, Kafka containers): the key counts and fractions are exact properties of the algorithms; lookup times are relative between configurations, not a capacity figure.';

// ------------------------------------------------------------------------------------------------------------ keys
function tenantIds(n: number): string[] {
  return Array.from({ length: n }, (_, i) => `t_${String(i + 1).padStart(7, '0')}`);
}

/** UUID-shaped ids from xorshift32 seeded 42: random-looking, reproducible. */
function uuids(n: number): string[] {
  let s = 42;
  const next = () => {
    s ^= s << 13;
    s ^= s >>> 17;
    s ^= s << 5;
    return s >>> 0;
  };
  const hex = (x: number) => x.toString(16).padStart(8, '0');
  return Array.from({ length: n }, () => {
    const a = hex(next()) + hex(next()) + hex(next()) + hex(next());
    return `${a.slice(0, 8)}-${a.slice(8, 12)}-4${a.slice(13, 16)}-a${a.slice(17, 20)}-${a.slice(20, 32)}`;
  });
}

const ids = (n: number) => Array.from({ length: n }, (_, i) => `node-${i}`);
function ring(nodes: { id: string; weight?: number }[], vnodesPerWeight = DEFAULT_VNODES_PER_WEIGHT, hash?: HashFn): HashRing {
  const r = new HashRing({ vnodesPerWeight, hash });
  for (const n of nodes) r.add(n);
  return r;
}
const round = (x: number, d = 4) => Number(x.toFixed(d));
const obj = (m: Map<string, number>) => Object.fromEntries([...m].sort());

// -------------------------------------------------------------------------------------------------------- movement
function movement(keys: Record<string, string[]>) {
  const schemes: Record<string, (nodes: string[]) => Router> = {
    ring: (ns) => ring(ns.map((id) => ({ id }))),
    modulo: (ns) => new ModuloRouter(ns),
    rendezvous: (ns) => new RendezvousRouter(ns.map((id) => ({ id }))),
  };
  const three = ids(3);
  const four = ids(4);
  const fourMinusOne = four.filter((id) => id !== 'node-1'); // remove a middle node: modulo indexes shift
  const out: Record<string, unknown>[] = [];
  for (const [keyset, ks] of Object.entries(keys)) {
    for (const [scheme, make] of Object.entries(schemes)) {
      const add = diff(make(three), make(four), ks);
      const rem = diff(make(four), make(fourMinusOne), ks);
      out.push({
        keyset,
        scheme,
        add_3_to_4: { moved: round(add.fraction), expected_ring: round(1 / 4), moved_to: obj(add.movedTo) },
        remove_1_of_4: { moved: round(rem.fraction), expected_ring: round(1 / 4), moved_from: obj(rem.movedFrom), moved_to: obj(rem.movedTo) },
      });
    }
  }
  return out;
}

// ----------------------------------------------------------------------------------------------------- vnode sweep
function loadStats(r: HashRing, hashes: Uint32Array) {
  const counts = new Map(r.nodeIds().map((id) => [id, 0]));
  for (let i = 0; i < hashes.length; i++) {
    const o = r.lookupHash(hashes[i]);
    counts.set(o, counts.get(o)! + 1);
  }
  const c = [...counts.values()];
  const avg = hashes.length / c.length;
  const sd = Math.sqrt(c.reduce((s, x) => s + (x - avg) ** 2, 0) / c.length);
  return { maxOverAvg: Math.max(...c) / avg, cv: sd / avg };
}

function vnodeSweep(keys: string[]) {
  const hashes = Uint32Array.from(keys, (k) => murmur3(k));
  return [1, 16, 64, 128, 256, 1024].map((v) => {
    const t0 = performance.now();
    const r4 = ring(ids(4).map((id) => ({ id })), v);
    const buildMs = performance.now() - t0;
    const s4 = loadStats(r4, hashes);
    let worst = 0;
    for (let n = 2; n <= 10; n++) worst = Math.max(worst, loadStats(ring(ids(n).map((id) => ({ id })), v), hashes).maxOverAvg);
    // lookup cost: hash + binary search, over every key, 3 rounds, best
    let best = Number.POSITIVE_INFINITY;
    for (let round_ = 0; round_ < 3; round_++) {
      const s = performance.now();
      for (let i = 0; i < keys.length; i++) r4.lookup(keys[i]);
      best = Math.min(best, performance.now() - s);
    }
    return {
      vnodes_per_weight: v,
      points_4_nodes: r4.points,
      max_over_avg_4_nodes: round(s4.maxOverAvg),
      stddev_over_avg_4_nodes: round(s4.cv),
      worst_max_over_avg_n2_to_n10: round(worst),
      lookup_ns: round((best * 1e6) / keys.length, 0),
      memory_bytes_4_nodes: r4.points * 12, // sorted hashes (4) + owners (4) + per-node hash arrays (4) per point
      build_ms_4_nodes: round(buildMs, 2),
    };
  });
}

// --------------------------------------------------------------------------------------------------------- weights
function weights(keys: string[]) {
  const nodes = [...ids(3).map((id) => ({ id, weight: 1 })), { id: 'big', weight: 2 }];
  const share = (r: Router) => {
    const c = new Map<string, number>();
    for (const k of keys) c.set(r.lookup(k), (c.get(r.lookup(k)) ?? 0) + 1);
    return Object.fromEntries([...c].sort().map(([id, n]) => [id, round(n / keys.length)]));
  };
  return {
    nodes,
    expected: { big: round(2 / 5), others: round(1 / 5) },
    ring: share(ring(nodes)),
    rendezvous: share(new RendezvousRouter(nodes)),
    moved_when_big_joins: round(diff(ring(nodes.slice(0, 3)), ring(nodes), keys).fraction),
  };
}

// ---------------------------------------------------------------------------------------------------- hash quality
function hashQuality(keys: Record<string, string[]>) {
  const fns: Record<string, HashFn> = { murmur3, fnv1a32, charSum };
  const out: Record<string, unknown>[] = [];
  for (const [keyset, ks] of Object.entries(keys)) {
    for (const [name, h] of Object.entries(fns)) {
      // raw spread: top 10 bits into 1024 buckets, chi-square / degrees of freedom (~1 when uniform)
      const buckets = new Float64Array(1024);
      for (const k of ks) buckets[(h(k) >>> 0) >>> 22]++;
      const exp = ks.length / 1024;
      let chi = 0;
      for (const b of buckets) chi += (b - exp) ** 2 / exp;
      const r = ring(ids(4).map((id) => ({ id })), DEFAULT_VNODES_PER_WEIGHT, h);
      const hashes = Uint32Array.from(ks, (k) => h(k) >>> 0);
      out.push({ keyset, hash: name, chi2_per_df_1024_buckets: round(chi / 1023, 2), ring_4_nodes_max_over_avg: round(loadStats(r, hashes).maxOverAvg) });
    }
  }
  return out;
}

// ---------------------------------------------------------------------------------------------------------- output
function table(rows: Record<string, unknown>[]): string {
  if (rows.length === 0) return '';
  const cols = Object.keys(rows[0]);
  const cell = (v: unknown) => (typeof v === 'object' && v !== null ? JSON.stringify(v) : String(v));
  return [`| ${cols.join(' | ')} |`, `| ${cols.map(() => '---').join(' | ')} |`, ...rows.map((r) => `| ${cols.map((c) => cell(r[c])).join(' | ')} |`)].join('\n');
}

function arg(name: string, def?: string): string | undefined {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : def;
}

function main() {
  const cmd = process.argv[2] ?? 'all';
  const smoke = process.argv.includes('--smoke');
  const n = smoke ? 10_000 : Number(arg('keys', '1000000'));
  if (!Number.isInteger(n) || n < 1000) throw new Error('--keys: an integer >= 1000');
  const keys = { tenant_ids: tenantIds(n), uuids: uuids(n) };
  const t0 = performance.now();
  const sections: Record<string, () => unknown> = {
    movement: () => movement(keys),
    vnode_sweep: () => vnodeSweep(keys.tenant_ids),
    weights: () => weights(keys.tenant_ids),
    hash_quality: () => hashQuality(keys),
  };
  const pick = cmd === 'all' ? Object.keys(sections) : [cmd.replace('-', '_')];
  const result: Record<string, unknown> = {};
  for (const s of pick) {
    if (!sections[s]) throw new Error(`unknown command ${cmd} (all | movement | vnode-sweep | weights | hash-quality)`);
    result[s] = sections[s]();
    const v = result[s];
    console.log(`\n## ${s} (${n} keys per key set)\n`);
    console.log(Array.isArray(v) ? table(v as Record<string, unknown>[]) : '```json\n' + JSON.stringify(v, null, 2) + '\n```');
  }
  if (cmd !== 'all' || smoke) return;
  let commit = 'unknown';
  try {
    commit = execFileSync('git', ['rev-parse', '--short', 'HEAD'], { cwd: ROOT, encoding: 'utf8' }).trim();
  } catch {
    /* not a git checkout */
  }
  const sweep = result.vnode_sweep as { vnodes_per_weight: number; worst_max_over_avg_n2_to_n10: number; lookup_ns: number }[];
  const chosen = sweep.find((s) => s.vnodes_per_weight === DEFAULT_VNODES_PER_WEIGHT)!;
  const out = {
    generated_at: new Date().toISOString(),
    commit,
    caveat: CAVEAT,
    machine: { cpu: os.cpus()[0]?.model, cpus: os.cpus().length, memory_gb: round(os.totalmem() / 2 ** 30, 1), node: process.version, platform: `${os.platform()} ${os.release()}` },
    keys_per_set: n,
    key_sets: { tenant_ids: 't_0000001 .. (sequential)', uuids: 'UUID-shaped, xorshift32 seeded 42' },
    default_vnodes_per_weight: {
      value: DEFAULT_VNODES_PER_WEIGHT,
      why: `the smallest count whose worst max/avg node load over N = 2..10 is below the PRD's 1.2 (here ${chosen.worst_max_over_avg_n2_to_n10}), lookup ${chosen.lookup_ns} ns`,
    },
    ...result,
    duration_s: round((performance.now() - t0) / 1000, 1),
  };
  const file = resolve(ROOT, arg('out', 'docs/generated/ring-bench.json')!);
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, `${JSON.stringify(out, null, 2)}\n`);
  console.log(`\nwrote ${file} (${out.duration_s} s)`);
}

main();
