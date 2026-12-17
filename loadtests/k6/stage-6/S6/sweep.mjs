// S6 Virtual node sweep and weights: what the number of virtual nodes (points per node on the hash ring) does to
// balance, lookup time, memory and build time, and whether weights give a node a proportional share.
//
//   node sweep.mjs --keys 1000000 --repeat 1 --out results.jsonl [--textfile ep_s6.prom]
//
// Repeat r uses node names r<r>-node-i (r = 1: node-i, as in production): the points of the ring are hashes of the
// names, so other names = another layout. Keys: sequential tenant ids t_0000001 ... (hashed once).
//
// part sweep    for every vnodes count V and node count N = 2..10: keys per node -> max/avg, min/avg, stddev/avg;
//               at N = 4 and 10: lookup ns (hash + binary search, best of 3 rounds over every key), murmur3 alone,
//               points, memory (bytes of the ring's typed arrays: 12 per point), build ms; adding a
//               4th node to 3: fraction moved and how evenly the 3 old nodes give their keys
// part weights  3 nodes of weight 1 + node "big" of weight W: big's share vs W/(3+W), for the ring at every V and for
//               rendezvous; keys moved when big joins (expected W/(3+W)) and when big goes from W to W+1
import { writeFileSync, appendFileSync, renameSync, rmSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

const HERE = dirname(fileURLToPath(import.meta.url));
const { HashRing, RendezvousRouter, murmur3, diff } = await import(resolve(HERE, "../../../../packages/hashring/dist/index.js"));

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const list = (k, d) => (args[k] ?? d).split(/[ ,]+/).filter(Boolean).map(Number);
const KEYS = Number(args.keys ?? 1_000_000);
const REPEAT = Number(args.repeat ?? 1);
const OUT = args.out ?? "/dev/stdout";
const TEXTFILE = args.textfile ?? "";
const PARTS = (args.parts ?? "sweep weights").split(/[ ,]+/);
const VNODES = list("vnodes", "1 16 64 128 256 1024 4096");
const NMIN = Number(args["n-min"] ?? 2), NMAX = Number(args["n-max"] ?? 10);
const TIMED_N = list("timed-n", "4 10");
const WEIGHTS = list("weights", "0.5 2 4");
const ROUNDS = 3;

const name = (i) => (REPEAT === 1 ? `node-${i}` : `r${REPEAT}-node-${i}`);
const BIG = REPEAT === 1 ? "big" : `r${REPEAT}-big`;
const keys = Array.from({ length: KEYS }, (_, i) => `t_${String(i + 1).padStart(7, "0")}`);
const hashes = Uint32Array.from(keys, (k) => murmur3(k) >>> 0);
const r4 = (x) => (x === null || Number.isNaN(x) ? "" : Math.round(x * 10000) / 10000);

function makeRing(v, nodes) {
  const r = new HashRing({ vnodesPerWeight: v });
  for (const n of nodes) r.add(typeof n === "string" ? { id: n } : n);
  return r;
}
function owned(r) {
  const c = new Map(r.nodeIds().map((id) => [id, 0]));
  for (let i = 0; i < hashes.length; i++) { const o = r.lookupHash(hashes[i]); c.set(o, c.get(o) + 1); }
  return c;
}
function balance(c) {
  const x = [...c.values()], avg = KEYS / x.length;
  const sd = Math.sqrt(x.reduce((s, v) => s + (v - avg) ** 2, 0) / x.length);
  return { max_over_avg: r4(Math.max(...x) / avg), min_over_avg: r4(Math.min(...x) / avg), cv: r4(sd / avg) };
}
function bestNs(fn) {
  let best = Infinity;
  for (let k = 0; k < ROUNDS; k++) { const t = process.hrtime.bigint(); fn(); best = Math.min(best, Number(process.hrtime.bigint() - t)); }
  return best / KEYS;
}
let sink = 0;
const hashNs = bestNs(() => { for (let i = 0; i < KEYS; i++) sink ^= murmur3(keys[i]); });

// ---- live textfile ------------------------------------------------------------------------------------------------
const series = [];
function publish(lines) {
  if (!TEXTFILE) return;
  series.push(...lines);
  const byName = {};
  for (const s of series) (byName[s.slice(0, s.indexOf("{"))] ??= []).push(s);
  writeFileSync(`${TEXTFILE}.tmp`, Object.entries(byName).map(([n, l]) => `# TYPE ${n} gauge\n${l.join("\n")}`).join("\n") + "\n");
  renameSync(`${TEXTFILE}.tmp`, TEXTFILE);
}
const emit = (row) => appendFileSync(OUT, JSON.stringify(row) + "\n");

writeFileSync(OUT, "");
const t0 = Date.now();

// ---- part sweep ---------------------------------------------------------------------------------------------------
if (PARTS.includes("sweep")) for (const v of VNODES) {
  for (let n = NMIN; n <= NMAX; n++) {
    const nodes = Array.from({ length: n }, (_, i) => name(i));
    const b = performance.now();
    const ring = makeRing(v, nodes);
    const buildMs = performance.now() - b;
    const bal = balance(owned(ring));
    const timed = TIMED_N.includes(n);
    const lookupNs = timed ? bestNs(() => { for (let i = 0; i < KEYS; i++) sink ^= ring.lookup(keys[i]).length; }) : null;
    const searchNs = timed ? bestNs(() => { for (let i = 0; i < KEYS; i++) sink ^= ring.lookupHash(hashes[i]).length; }) : null;
    // movement 3 -> 4: who gives the new node its keys
    let moved = "", giverMaxOverMin = "", giverCv = "";
    if (n === 4) {
      const d = diff(makeRing(v, nodes.slice(0, 3)), ring, keys);
      const g = nodes.slice(0, 3).map((id) => d.movedFrom.get(id) ?? 0);
      const ga = g.reduce((s, x) => s + x, 0) / 3;
      moved = r4(d.fraction);
      giverMaxOverMin = Math.min(...g) === 0 ? "inf" : r4(Math.max(...g) / Math.min(...g));
      giverCv = r4(Math.sqrt(g.reduce((s, x) => s + (x - ga) ** 2, 0) / 3) / ga);
    }
    const row = {
      testid: `s6-sweep-v${v}-n${n}-r${REPEAT}`, phase: "sweep", repeat: REPEAT, vnodes: v, nodes: n, points: ring.points,
      ...bal, theory_cv: r4(1 / Math.sqrt(v)),
      lookup_ns: timed ? Math.round(lookupNs) : "", search_ns: timed ? Math.round(searchNs) : "", hash_ns: timed ? Math.round(hashNs) : "",
      memory_bytes: ring.points * 12, build_ms: r4(buildMs),
      moved_3_to_4: moved, givers_max_over_min: giverMaxOverMin, givers_cv: giverCv,
    };
    emit(row);
    const L = `repeat="${REPEAT}",vnodes="${v}",nodes="${n}"`;
    publish([`ep_s6_max_over_avg{${L}} ${row.max_over_avg}`, `ep_s6_cv{${L}} ${row.cv}`, `ep_s6_build_ms{${L}} ${row.build_ms}`,
      `ep_s6_memory_bytes{${L}} ${row.memory_bytes}`,
      ...(timed ? [`ep_s6_lookup_ns{${L}} ${row.lookup_ns}`, `ep_s6_search_ns{${L}} ${row.search_ns}`] : []),
      ...(n === 4 && giverCv !== "" ? [`ep_s6_givers_cv{${L}} ${giverCv}`] : [])]);
  }
  console.error(`[s6] repeat ${REPEAT} sweep v=${v} done (${((Date.now() - t0) / 1000).toFixed(1)} s)`);
}

// ---- part weights -------------------------------------------------------------------------------------------------
if (PARTS.includes("weights")) for (const w of WEIGHTS) {
  const small = Array.from({ length: 3 }, (_, i) => ({ id: name(i), weight: 1 }));
  const all = [...small, { id: BIG, weight: w }];
  const expected = w / (3 + w);
  const routers = [
    ...VNODES.map((v) => ({ scheme: "ring", v, before: () => makeRing(v, small), make: (ns) => makeRing(v, ns) })),
    { scheme: "rendezvous", v: "", before: () => new RendezvousRouter(small), make: (ns) => new RendezvousRouter(ns) },
  ];
  for (const r of routers) {
    const router = r.make(all);
    let big = 0;
    if (r.scheme === "ring") big = owned(router).get(BIG);
    else for (let i = 0; i < KEYS; i++) if (router.lookup(keys[i]) === BIG) big++;
    const share = big / KEYS;
    const join = diff(r.before(), router, keys).fraction;
    const heavier = diff(router, r.make([...small, { id: BIG, weight: w + 1 }]), keys).fraction;
    const row = {
      testid: `s6-weights-w${w}-${r.scheme}${r.v}-r${REPEAT}`, phase: "weights", repeat: REPEAT, scheme: r.scheme, vnodes: r.v,
      big_weight: w, big_points: r.scheme === "ring" ? router.pointsFor(w) : "", small_points: r.scheme === "ring" ? router.pointsFor(1) : "",
      big_share: r4(share), expected_share: r4(expected), share_over_expected: r4(share / expected),
      moved_on_join: r4(join), expected_on_join: r4(expected),
      moved_on_reweight: r4(heavier), expected_on_reweight: r4((w + 1) / (4 + w) - expected),
    };
    emit(row);
    const L = `repeat="${REPEAT}",scheme="${r.scheme}",vnodes="${r.v}",weight="${w}"`;
    publish([`ep_s6_weight_share_ratio{${L}} ${row.share_over_expected}`]);
  }
  console.error(`[s6] repeat ${REPEAT} weights w=${w} done (${((Date.now() - t0) / 1000).toFixed(1)} s)`);
}
if (TEXTFILE && args["keep-textfile"] !== "1") rmSync(TEXTFILE, { force: true });
if (sink === 0.5) console.error(""); // keep the timed loops from being optimized away
