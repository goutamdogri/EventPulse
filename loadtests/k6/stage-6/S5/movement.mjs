// S5 Modulo vs consistent hashing: how many keys move when a node is added or removed, and where they go.
//
//   node movement.mjs --keys 1000000 --repeat 1 --out results.jsonl [--textfile ep_s5.prom]
//
// One repeat = one set of node names (repeat 1: node-0, node-1, ...; repeat r > 1: r<r>-node-0, ...) and one UUID
// seed (r). The algorithms are deterministic, so repeats differ only by where the names put the ring's points and by
// which random keys are used: that is the variation I want to see.
//
// For every keyset (sequential tenant ids, random UUIDs) and scheme it assigns every key to a node for every node
// list it needs (1..10 nodes, and 4 nodes minus node-1, and 3 nodes minus node-1), then compares two assignments:
//   transitions  add (3 -> 4), remove_newest (4 -> 3, node-3 leaves), remove_middle (4 -> 3, node-1 leaves),
//                remove_of_3 (3 -> 2, node-1 leaves)
//   sweep        add N -> N+1 for N = 1..9
// Output: one JSON line per comparison (fraction moved, the minimum that had to move, the share of moved keys that
// went between nodes present before AND after = unnecessary moves, how many nodes gave or received keys, the per-node
// counts, balance before and after, lookup ns/op).
//
// Schemes (packages/hashring, built to dist/):
//   modulo      hash(key) % N over the node list (ModuloRouter, comparison only)
//   ring        HashRing with the EventPulse default of 256 virtual nodes per node
//   ring-v1     HashRing with 1 point per node (the textbook ring without virtual nodes)
//   rendezvous  highest random weight (RendezvousRouter): every node scores every key, the best wins
import { writeFileSync, appendFileSync, renameSync, rmSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

const HERE = dirname(fileURLToPath(import.meta.url));
const lib = await import(resolve(HERE, "../../../../packages/hashring/dist/index.js"));
const { HashRing, ModuloRouter, RendezvousRouter, murmur3, DEFAULT_VNODES_PER_WEIGHT } = lib;

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const KEYS = Number(args.keys ?? 1_000_000);
const REPEAT = Number(args.repeat ?? 1);
const OUT = args.out ?? "/dev/stdout";
const TEXTFILE = args.textfile ?? "";
const SCHEMES = (args.schemes ?? "modulo ring ring-v1 rendezvous").split(/[ ,]+/).filter(Boolean);
const KEYSETS = (args.keysets ?? "tenant uuid").split(/[ ,]+/).filter(Boolean);
const SWEEP_MAX = Number(args["sweep-max"] ?? 10);
const LOOKUP_SAMPLE = Math.min(KEYS, 200_000);

// ---- keys (the same generators as tools/ring-bench) ---------------------------------------------------------------
const tenantIds = (n) => Array.from({ length: n }, (_, i) => `t_${String(i + 1).padStart(7, "0")}`);
function uuids(n, seed) {
  let s = (42 + seed * 7919) >>> 0 || 1; // xorshift32, never 0
  const next = () => { s ^= s << 13; s ^= s >>> 17; s ^= s << 5; return s >>> 0; };
  const hex = (x) => x.toString(16).padStart(8, "0");
  return Array.from({ length: n }, () => {
    const a = hex(next()) + hex(next()) + hex(next()) + hex(next());
    return `${a.slice(0, 8)}-${a.slice(8, 12)}-4${a.slice(13, 16)}-a${a.slice(17, 20)}-${a.slice(20, 32)}`;
  });
}

// ---- nodes and routers --------------------------------------------------------------------------------------------
const name = (i) => (REPEAT === 1 ? `node-${i}` : `r${REPEAT}-node-${i}`);
const first = (n) => Array.from({ length: n }, (_, i) => name(i));
const make = {
  modulo: (ns) => new ModuloRouter(ns),
  ring: (ns) => { const r = new HashRing({ vnodesPerWeight: DEFAULT_VNODES_PER_WEIGHT }); ns.forEach((id) => r.add({ id })); return r; },
  "ring-v1": (ns) => { const r = new HashRing({ vnodesPerWeight: 1 }); ns.forEach((id) => r.add({ id })); return r; },
  rendezvous: (ns) => new RendezvousRouter(ns.map((id) => ({ id }))),
};
for (const s of SCHEMES) if (!make[s]) throw new Error(`unknown scheme ${s}`);

// node lists by label; every assignment is computed once and reused by the comparisons
const lists = {};
for (let n = 1; n <= SWEEP_MAX; n++) lists[`n${n}`] = first(n);
lists["n4-minus-1"] = first(4).filter((id) => id !== name(1));
lists["n3-minus-1"] = first(3).filter((id) => id !== name(1));
const comparisons = [
  { phase: "transition", transition: "add", from: "n3", to: "n4" },
  { phase: "transition", transition: "remove_newest", from: "n4", to: "n3" },
  { phase: "transition", transition: "remove_middle", from: "n4", to: "n4-minus-1" },
  { phase: "transition", transition: "remove_of_3", from: "n3", to: "n3-minus-1" },
  ...Array.from({ length: SWEEP_MAX - 1 }, (_, i) => ({ phase: "sweep", transition: `add_${i + 1}_${i + 2}`, from: `n${i + 1}`, to: `n${i + 2}` })),
];
const allNames = first(SWEEP_MAX);
const idx = new Map(allNames.map((n, i) => [n, i]));

// ---- live textfile: the results so far, for the dashboard ---------------------------------------------------------
const series = [];
function publish(row) {
  if (!TEXTFILE) return;
  const L = `repeat="${REPEAT}",keyset="${row.keyset}",scheme="${row.scheme}",transition="${row.transition}"`;
  series.push(`ep_s5_moved_fraction{${L}} ${row.moved_frac}`, `ep_s5_minimum_fraction{${L}} ${row.minimum_frac}`,
    `ep_s5_unnecessary_fraction{${L}} ${row.unnecessary_frac}`, `ep_s5_max_over_avg{${L},state="after"} ${row.max_over_avg_after}`,
    `ep_s5_lookup_ns{${L}} ${row.lookup_ns}`);
  if (row.phase === "transition" && row.transition === "add") {
    for (const [node, n] of Object.entries(row._to)) series.push(`ep_s5_moved_keys{${L},direction="to",node="${node}"} ${n}`);
    for (const [node, n] of Object.entries(row._from)) series.push(`ep_s5_moved_keys{${L},direction="from",node="${node}"} ${n}`);
  }
  const byName = {};
  for (const s of series) (byName[s.slice(0, s.indexOf("{"))] ??= []).push(s);
  const text = Object.entries(byName).map(([n, l]) => `# TYPE ${n} gauge\n${l.join("\n")}`).join("\n") + "\n";
  writeFileSync(`${TEXTFILE}.tmp`, text); renameSync(`${TEXTFILE}.tmp`, TEXTFILE);
}

// ---- measuring ----------------------------------------------------------------------------------------------------
function assign(router, keys) {
  const a = new Uint8Array(keys.length);
  for (let i = 0; i < keys.length; i++) a[i] = idx.get(router.lookup(keys[i]));
  return a;
}
function lookupNs(router, keys) {
  let sink = 0;
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < LOOKUP_SAMPLE; i++) sink += router.lookup(keys[i]).length;
  const ns = Number(process.hrtime.bigint() - t0) / LOOKUP_SAMPLE;
  return sink > 0 ? ns : ns;
}
function counts(a, nodes) {
  const c = new Float64Array(SWEEP_MAX);
  for (let i = 0; i < a.length; i++) c[a[i]]++;
  return nodes.map((n) => c[idx.get(n)]);
}
const maxOverAvg = (c) => Math.max(...c) / (c.reduce((s, x) => s + x, 0) / c.length);
const r4 = (x) => Math.round(x * 10000) / 10000;
const short = (n) => n.replace(/^r\d+-/, ""); // node-1 in every repeat, so the columns line up

writeFileSync(OUT, "");
const t0 = Date.now();
for (const keyset of KEYSETS) {
  const keys = keyset === "tenant" ? tenantIds(KEYS) : uuids(KEYS, REPEAT);
  for (const scheme of SCHEMES) {
    const routers = {}, assigned = {}, buildMs = {};
    const need = new Set(comparisons.flatMap((c) => [c.from, c.to]));
    for (const label of need) {
      const b = performance.now(); routers[label] = make[scheme](lists[label]); buildMs[label] = performance.now() - b;
      assigned[label] = assign(routers[label], keys);
    }
    for (const c of comparisons) {
      const before = lists[c.from], after = lists[c.to], A = assigned[c.from], B = assigned[c.to];
      const beforeSet = new Set(before), afterSet = new Set(after);
      let moved = 0, unnecessary = 0;
      const to = {}, from = {};
      for (let i = 0; i < A.length; i++) {
        if (A[i] === B[i]) continue;
        moved++;
        const a = allNames[A[i]], b = allNames[B[i]];
        if (afterSet.has(a) && beforeSet.has(b)) unnecessary++; // neither end joined or left: a move nothing required
        to[short(b)] = (to[short(b)] ?? 0) + 1; from[short(a)] = (from[short(a)] ?? 0) + 1;
      }
      const added = after.filter((n) => !beforeSet.has(n)), removed = before.filter((n) => !afterSet.has(n));
      // the least that must move: the keys the new node ends up owning (add), or the keys the leaving node owned
      const cb = counts(A, before), ca = counts(B, after);
      const minimum = added.length ? ca[after.indexOf(added[0])] : cb[before.indexOf(removed[0])];
      const row = {
        testid: `s5-${c.transition}-${keyset}-${scheme}-n${REPEAT}`, phase: c.phase, repeat: REPEAT, keyset, scheme,
        transition: c.transition, nodes_before: before.length, nodes_after: after.length, keys: KEYS, moved,
        moved_frac: r4(moved / KEYS), minimum_frac: r4(minimum / KEYS),
        theory_ring: r4(added.length ? 1 / after.length : 1 / before.length),
        theory_modulo: r4(c.phase === "sweep" || c.transition === "add" ? before.length / after.length : NaN) || "",
        unnecessary_frac: r4(moved ? unnecessary / moved : 0),
        givers: added.length ? Object.keys(from).length : "", receivers: removed.length ? Object.keys(to).length : "",
        moved_to: Object.entries(to).sort().map(([n, k]) => `${n}:${k}`).join(" "),
        moved_from: Object.entries(from).sort().map(([n, k]) => `${n}:${k}`).join(" "),
        max_over_avg_before: r4(maxOverAvg(cb)), max_over_avg_after: r4(maxOverAvg(ca)),
        lookup_ns: Math.round(lookupNs(routers[c.to], keys)), build_ms: r4(buildMs[c.to]),
      };
      appendFileSync(OUT, JSON.stringify(row) + "\n");
      publish({ ...row, _to: to, _from: from });
    }
    console.error(`[s5] repeat ${REPEAT} ${keyset} ${scheme} done (${((Date.now() - t0) / 1000).toFixed(1)} s)`);
  }
}
if (TEXTFILE && args["keep-textfile"] !== "1") rmSync(TEXTFILE, { force: true });
