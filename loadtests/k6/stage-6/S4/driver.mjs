// S4 Partition pruning and retention: the client side of every measurement.
//
//   node driver.mjs --mode query --table <ev_flat|ev_part> --query <name> --duration <s> --concurrency <c>
//       closed-loop latency of one query shape on one table (random parameters every call), then EXPLAIN probes:
//       custom plan (EXPLAIN ANALYZE with the values) and generic plan (PREPARE + plan_cache_mode=force_generic_plan +
//       EXPLAIN ANALYZE EXECUTE): planning ms, execution ms, partitions in the plan, partitions actually scanned,
//       "Subplans Removed" (runtime pruning), shared buffers hit/read.
//   node driver.mjs --mode bg --table <t> --query <name>
//       the same loop without probes until SIGTERM: the background reader while run.sh deletes or drops a month.
//   node driver.mjs --mode plan --table ev_many
//       planner cost of a table with many partitions: planning ms (pruned, generic, unpruned, single-row INSERT),
//       first query on a new connection vs the second, backend memory, locks held by an unpruned query.
//
// Connection: directly to pg-s1 (PGHOST/PGPORT/PGUSER/PGPASSWORD, database PGDATABASE), no PgBouncer: S4 is about
// the planner and the storage, not about connections. --textfile: live ep_s4_* metrics once a second.
//
// Data model (created by run.sh): id bigint, tenant_id int (0..999), ts timestamptz spread evenly over 2026,
// kind smallint, payload text. PRIMARY KEY (id, ts), INDEX (tenant_id, ts). ROWS rows, id 1..ROWS.
import { createRequire } from "node:module";
import { writeFileSync, renameSync, rmSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

const HERE = dirname(fileURLToPath(import.meta.url));
const require = createRequire(resolve(HERE, "../../../../packages/pg/package.json"));
const { Client } = require("pg");

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const num = (k, d) => (args[k] === undefined ? d : Number(args[k]));
const MODE = args.mode;
const TABLE = args.table;
const QUERY = args.query ?? "key_hour";
const TESTID = args.testid ?? `s4-${MODE}-${TABLE}-${QUERY}`;
const PART = args.part ?? MODE;
const DURATION_S = num("duration", 15);
const CONC = num("concurrency", 2);
const ROWS = num("rows", 20_000_000); //      id range of the table (by_id picks ids in 1..ROWS)
const PROBES = num("probes", 5); //           EXPLAIN ANALYZE repeats per plan kind (median reported)
const TEXTFILE = args.textfile ?? "";
if (!["query", "bg", "plan"].includes(MODE)) throw new Error(`unknown --mode ${MODE}`);
if (!/^[a-z0-9_]+$/.test(TABLE ?? "")) throw new Error("--table: a plain table name");

// ---- the query shapes ---------------------------------------------------------------------------------------------
const YEAR0 = Date.UTC(2026, 0, 1), YEAR1 = Date.UTC(2027, 0, 1), HOUR = 3600e3;
const rnd = (n) => Math.floor(Math.random() * n);
const iso = (ms) => new Date(ms).toISOString();
const months = Array.from({ length: 12 }, (_, m) => [Date.UTC(2026, m, 1), Date.UTC(2026, m + 1, 1)]);
const MIN_MONTH = num("min-month", 0); //     months before this one were removed by the retention part
const randHour = () => YEAR0 + rnd((YEAR1 - YEAR0) / HOUR) * HOUR;
const QUERIES = {
  // partition key range of one hour + tenant: plan-time pruning to one partition, index scan
  key_hour: { types: ["int", "timestamptz", "timestamptz"],
    sql: (t) => `SELECT count(*), max(payload) FROM ${t} WHERE tenant_id = $1 AND ts >= $2 AND ts < $3`,
    params: () => { const h = randHour(); return [rnd(1000), iso(h), iso(h + HOUR)]; } },
  // partition key range of one whole month, no other filter: one partition read completely vs (no index starts with
  // ts) the whole unpartitioned table
  key_month: { types: ["timestamptz", "timestamptz"],
    sql: (t) => `SELECT count(*), avg(kind) FROM ${t} WHERE ts >= $1 AND ts < $2`,
    params: () => { const [a, b] = months[MIN_MONTH + rnd(12 - MIN_MONTH)]; return [iso(a), iso(b)]; } },
  // no partition key: the newest 20 rows of a tenant (index (tenant_id, ts) in every partition)
  tenant_latest: { types: ["int"],
    sql: (t) => `SELECT id, ts FROM ${t} WHERE tenant_id = $1 ORDER BY ts DESC LIMIT 20`,
    params: () => [rnd(1000)] },
  // no partition key: one row by id (PRIMARY KEY (id, ts) has id first, but every partition has its own index)
  by_id: { types: ["bigint"],
    sql: (t) => `SELECT * FROM ${t} WHERE id = $1`,
    params: () => [1 + rnd(ROWS)] },
  // the partition key inside a function: the planner cannot prune, every row of every partition is checked
  func_day: { types: ["timestamptz"],
    sql: (t) => `SELECT count(*) FROM ${t} WHERE date_trunc('day', ts, 'UTC') = $1`,
    params: () => [iso(YEAR0 + rnd(365) * 24 * HOUR)] },
};
const Q = QUERIES[QUERY];
if (!Q) throw new Error(`unknown --query ${QUERY}`);

async function connect(name) {
  const c = new Client({ application_name: name });
  c.on("error", () => {});
  await c.connect();
  return c;
}
const now = () => performance.now();
const pct = (s, q) => (s.length ? s[Math.max(0, Math.min(s.length - 1, Math.ceil(q * s.length) - 1))] : null);
const med = (a) => pct([...a].sort((x, y) => x - y), 0.5);
const r2 = (v) => (v === null || v === undefined || Number.isNaN(v) ? "" : Math.round(v * 100) / 100);

// ---- live textfile ------------------------------------------------------------------------------------------------
let window = [], ops = 0, errs = 0;
const L = `part="${PART}",table="${TABLE}",query="${QUERY}",testid="${TESTID}"`;
function writeTextfile() {
  if (!TEXTFILE) return;
  const w = window.sort((a, b) => a - b); window = [];
  const lines = [
    "# TYPE ep_s4_ops_total counter", `ep_s4_ops_total{${L},outcome="ok"} ${ops}`, `ep_s4_ops_total{${L},outcome="error"} ${errs}`,
    "# TYPE ep_s4_latency_p50_ms gauge", `ep_s4_latency_p50_ms{${L}} ${pct(w, 0.5) ?? 0}`,
    "# TYPE ep_s4_latency_p99_ms gauge", `ep_s4_latency_p99_ms{${L}} ${pct(w, 0.99) ?? 0}`,
    "# TYPE ep_s4_latency_max_ms gauge", `ep_s4_latency_max_ms{${L}} ${w.at(-1) ?? 0}`,
  ];
  writeFileSync(`${TEXTFILE}.tmp`, lines.join("\n") + "\n");
  renameSync(`${TEXTFILE}.tmp`, TEXTFILE);
}
const ticker = setInterval(writeTextfile, 1000);

// ---- the latency loop ---------------------------------------------------------------------------------------------
// Unnamed statements (node-postgres default): Postgres plans every call with the actual values (custom plan), as a
// service without prepared statements does. The generic-plan case is in the probes.
let stop = false;
process.on("SIGTERM", () => { stop = true; });
process.on("SIGINT", () => { stop = true; });
async function loop(seconds) {
  const lat = [];
  const end = seconds ? now() + seconds * 1000 : Infinity;
  await Promise.all(Array.from({ length: CONC }, async (_, k) => {
    const c = await connect(`s4-${MODE}-${k}`);
    while (!stop && now() < end) {
      const t0 = now();
      try { await c.query(Q.sql(TABLE), Q.params()); const d = now() - t0; lat.push(d); window.push(d); ops++; }
      catch { errs++; }
    }
    await c.end().catch(() => {});
  }));
  return lat.sort((a, b) => a - b);
}
const latStats = (lat, secs) => ({
  iterations: lat.length, qps: r2(lat.length / secs), p50_ms: r2(pct(lat, 0.5)), p95_ms: r2(pct(lat, 0.95)),
  p99_ms: r2(pct(lat, 0.99)), max_ms: r2(lat.at(-1) ?? null), errors: errs,
});

// ---- EXPLAIN helpers ----------------------------------------------------------------------------------------------
function walk(node, acc) {
  if (node["Relation Name"]) {
    acc.inPlan.add(node["Relation Name"]);
    if ((node["Actual Loops"] ?? 0) > 0) acc.scanned.add(node["Relation Name"]);
  }
  acc.removed += node["Subplans Removed"] ?? 0;
  for (const p of node.Plans ?? []) walk(p, acc);
  return acc;
}
function readPlan(json) {
  const top = json[0];
  const acc = walk(top.Plan, { inPlan: new Set(), scanned: new Set(), removed: 0 });
  return { plan: top["Planning Time"], exec: top["Execution Time"], inPlan: acc.inPlan.size, scanned: acc.scanned.size,
    removed: acc.removed, hit: top.Plan["Shared Hit Blocks"] ?? 0, read: top.Plan["Shared Read Blocks"] ?? 0 };
}
const lit = (c, v) => (typeof v === "number" ? String(v) : c.escapeLiteral(String(v)));
async function explainCustom(c, sql, params) {
  // the values inlined, so the planner sees them like it does for an unnamed statement with parameters
  let s = sql; params.forEach((v, i) => { s = s.replaceAll(`$${i + 1}`, lit(c, v)); });
  return readPlan((await c.query(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${s}`)).rows[0]["QUERY PLAN"]);
}
async function explainGeneric(c, name, sql, types, params) {
  await c.query(`DEALLOCATE ALL`);
  await c.query(`PREPARE ${name} (${types.join(", ")}) AS ${sql}`);
  await c.query(`SET plan_cache_mode = force_generic_plan`);
  const r = readPlan((await c.query(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE ${name} (${params.map((v) => lit(c, v)).join(", ")})`)).rows[0]["QUERY PLAN"]);
  await c.query(`RESET plan_cache_mode`);
  return r;
}
function summarizeProbes(list, prefix) {
  const m = (k) => r2(med(list.map((x) => x[k])));
  return { [`${prefix}plan_ms`]: m("plan"), [`${prefix}exec_ms`]: m("exec"), [`${prefix}parts_in_plan`]: list[0]?.inPlan ?? "",
    [`${prefix}parts_scanned`]: m("scanned"), [`${prefix}subplans_removed`]: list[0]?.removed ?? "",
    [`${prefix}buf_hit`]: m("hit"), [`${prefix}buf_read`]: m("read") };
}

// ---- modes --------------------------------------------------------------------------------------------------------
async function modeQuery() {
  const t0 = now();
  const lat = await loop(DURATION_S);
  const res = { table: TABLE, query: QUERY, concurrency: CONC, ...latStats(lat, (now() - t0) / 1000) };
  const c = await connect("s4-probe");
  const custom = [], generic = [];
  for (let i = 0; i < PROBES; i++) custom.push(await explainCustom(c, Q.sql(TABLE), Q.params()));
  for (let i = 0; i < PROBES; i++) generic.push(await explainGeneric(c, "s4g", Q.sql(TABLE), Q.types, Q.params()));
  await c.end();
  return { ...res, ...summarizeProbes(custom, ""), ...summarizeProbes(generic, "generic_") };
}

async function modeBg() {
  const t0 = now();
  const lat = await loop(0); // until SIGTERM
  return { table: TABLE, query: QUERY, concurrency: CONC, ...latStats(lat, (now() - t0) / 1000) };
}

async function modePlan() {
  const pruned = QUERIES.key_hour, unpruned = QUERIES.by_id;
  // 1. a new connection knows nothing about the table: its first query builds the relation cache entries (the
  //    parent, the partition bounds, the partitions it touches). Measured on fresh connections.
  const first = [], second = [], mem = [], cache = [], locks = [];
  for (let i = 0; i < PROBES; i++) {
    const c = await connect("s4-plan-fresh");
    let t = now(); await c.query(pruned.sql(TABLE), pruned.params()); first.push(now() - t);
    t = now(); await c.query(pruned.sql(TABLE), pruned.params()); second.push(now() - t);
    // an unpruned query in a transaction: one lock per partition and per index it opened, held until the end
    await c.query("BEGIN");
    await c.query(unpruned.sql(TABLE), unpruned.params());
    locks.push(Number((await c.query("SELECT count(*) AS n FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'relation'")).rows[0].n));
    await c.query("COMMIT");
    const m = (await c.query(`SELECT sum(total_bytes) AS total, sum(total_bytes) FILTER (WHERE name = 'CacheMemoryContext') AS cache
                              FROM pg_backend_memory_contexts`)).rows[0];
    mem.push(Number(m.total) / 2 ** 20); cache.push(Number(m.cache) / 2 ** 20);
    await c.end();
  }
  // 2. planning time on a warm connection
  const c = await connect("s4-plan");
  const pc = [], pg = [], pu = [], pi = [];
  for (let i = 0; i < PROBES; i++) pc.push(await explainCustom(c, pruned.sql(TABLE), pruned.params()));
  for (let i = 0; i < PROBES; i++) pg.push(await explainGeneric(c, "s4g", pruned.sql(TABLE), pruned.types, pruned.params()));
  for (let i = 0; i < PROBES; i++) pu.push(await explainCustom(c, unpruned.sql(TABLE), unpruned.params()));
  for (let i = 0; i < PROBES; i++) {
    // a single-row INSERT: the planner has to find the one partition for the row (rolled back)
    await c.query("BEGIN");
    const id = 900_000_000 + i;
    pi.push(readPlan((await c.query(`EXPLAIN (ANALYZE, FORMAT JSON) INSERT INTO ${TABLE} (id, tenant_id, ts, kind, payload)
                                     VALUES (${id}, 1, '${iso(randHour())}', 1, 'x')`)).rows[0]["QUERY PLAN"]));
    await c.query("ROLLBACK");
  }
  await c.end();
  // 3. latency of the pruned query in a loop (unnamed statements: planned every call)
  const t0 = now();
  const lat = await loop(DURATION_S);
  return {
    table: TABLE, first_query_ms: r2(med(first)), second_query_ms: r2(med(second)),
    backend_mem_mb: r2(med(mem)), cache_mem_mb: r2(med(cache)), locks_unpruned: med(locks),
    pruned_plan_ms: r2(med(pc.map((x) => x.plan))), pruned_exec_ms: r2(med(pc.map((x) => x.exec))), pruned_parts_in_plan: pc[0].inPlan,
    generic_plan_ms: r2(med(pg.map((x) => x.plan))), generic_exec_ms: r2(med(pg.map((x) => x.exec))),
    generic_parts_in_plan: pg[0].inPlan, generic_subplans_removed: pg[0].removed,
    unpruned_plan_ms: r2(med(pu.map((x) => x.plan))), unpruned_exec_ms: r2(med(pu.map((x) => x.exec))), unpruned_parts_scanned: pu[0].scanned,
    insert_plan_ms: r2(med(pi.map((x) => x.plan))), insert_exec_ms: r2(med(pi.map((x) => x.exec))),
    ...Object.fromEntries(Object.entries(latStats(lat, (now() - t0) / 1000)).map(([k, v]) => [`loop_${k}`, v])),
  };
}

let result;
try {
  result = await { query: modeQuery, bg: modeBg, plan: modePlan }[MODE]();
} finally {
  clearInterval(ticker);
  if (TEXTFILE) rmSync(TEXTFILE, { force: true });
}
const row = { testid: TESTID, phase: PART, ...result };
writeFileSync(args.out ?? "/dev/stdout", JSON.stringify(row) + "\n");
console.error(`[s4 driver] ${TESTID}: ${JSON.stringify(result)}`);
process.exit(0);
