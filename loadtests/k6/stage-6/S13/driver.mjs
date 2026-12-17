// S13 Fan-out tail latency: one run = the real ShardRouter.scatter over N shards in a closed loop.
//
//   node driver.mjs --scenario <s> --shards <N> --rep <n> --out <result.json>
//
// The router gets a stub directory whose map has exactly N active shards, the first N of SHARD_ORDER (s2 s3 s4 s1),
// each through its Toxiproxy proxy (`make toxiproxy`: pg-shard-2..4 on :15442-15444, the core Postgres "pg" on
// :15434), so the real directory is not touched and a shard can be slowed at the network. s2 is the slow shard.
// Every scatter runs one query on every shard:
//   SELECT pg_sleep(CASE WHEN random() < $p THEN $tail_s ELSE 0 END), count(*) FROM tenants
// Scenarios:
//   baseline         p = 0, no toxic: the fan-out cost alone
//   tail             p = TAIL_P (0.005) on every shard, + TAIL_MS (50) when it hits: rare slowness per shard
//   slow             s2 gets a Toxiproxy latency toxic of SLOW_MS (100) on every response
//   timeout-partial  s2 latency TIMEOUT_LAT_MS (150) +- TIMEOUT_JITTER_MS (100), per-shard timeout TIMEOUT_MS (200),
//                    mode partial (the gather returns what arrived, marked partial)
//   timeout-strict   the same, mode all-or-error (a missing shard fails the whole query)
// CONCURRENCY (8) scatters at a time for DURATION_S (20) after WARM_S (3).
// Env: POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env), TOXI_URL (http://localhost:8474), PG_HOST (localhost),
//      SHARD_ORDER ("s2:15442 s3:15443 s4:15444 s1:15434"), TEXTFILE, and the knobs above.
import { createRequire } from "node:module";
import { renameSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, "../../../..");
const SR = resolve(REPO, "packages/shard-router");
const req = createRequire(resolve(SR, "package.json"));
const { Registry, Counter, Gauge } = await import(pathToFileURL(req.resolve("@prometheus-io/client")).href);
const { ShardRouter, ScatterError } = await import(pathToFileURL(resolve(SR, "dist/index.js")).href);

// ---- arguments and settings ----------------------------------------------------------------------------------------
const SCENARIOS = ["baseline", "tail", "slow", "timeout-partial", "timeout-strict"];
const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const SCENARIO = arg("scenario", "baseline"), N = Number(arg("shards", 1)), REP = Number(arg("rep", 1)), OUT = arg("out", "");
if (!SCENARIOS.includes(SCENARIO)) throw new Error(`unknown scenario ${SCENARIO} (${SCENARIOS.join(" | ")})`);
const E = process.env, num = (k, d) => Number(E[k] ?? d);
const ORDER = (E.SHARD_ORDER ?? "s2:15442 s3:15443 s4:15444 s1:15434").trim().split(/\s+/).map((x) => { const [id, port] = x.split(":"); return { id, port }; });
if (!(N >= 1 && N <= ORDER.length)) throw new Error(`--shards must be 1..${ORDER.length}`);
const CONCURRENCY = num("CONCURRENCY", 8), DURATION_S = num("DURATION_S", 20), WARM_S = num("WARM_S", 3);
const TAIL_P = num("TAIL_P", 0.005), TAIL_MS = num("TAIL_MS", 50), SLOW_MS = num("SLOW_MS", 100);
const TIMEOUT_LAT_MS = num("TIMEOUT_LAT_MS", 150), TIMEOUT_JITTER_MS = num("TIMEOUT_JITTER_MS", 100), TIMEOUT_MS = num("TIMEOUT_MS", 200);
const TOXI_URL = E.TOXI_URL ?? "http://localhost:8474", PG_HOST = E.PG_HOST ?? "localhost", TEXTFILE = E.TEXTFILE ?? "";
const SLOW_ID = ORDER[0].id, SLOW_PROXY = { s1: "pg", s2: "pg-shard-2", s3: "pg-shard-3", s4: "pg-shard-4" }[SLOW_ID];
const user = E.POSTGRES_USER, pass = E.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error("POSTGRES_USER / POSTGRES_PASSWORD missing (source infra/compose/.env)");
const log = (s) => process.stderr.write(`[s13 driver ${new Date().toISOString().slice(11, 19)}] ${s}\n`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const r2 = (x) => (x === null || x === undefined || !Number.isFinite(x) ? null : Math.round(x * 100) / 100);

const tail = SCENARIO === "tail";
const toxic = SCENARIO === "slow" ? { latency: SLOW_MS, jitter: 0 } : SCENARIO.startsWith("timeout") ? { latency: TIMEOUT_LAT_MS, jitter: TIMEOUT_JITTER_MS } : null;
const mode = SCENARIO === "timeout-strict" ? "all-or-error" : "partial";
const timeoutMs = SCENARIO.startsWith("timeout") ? TIMEOUT_MS : num("NO_TIMEOUT_MS", 5000);

// ---- Toxiproxy ----------------------------------------------------------------------------------------------------
const toxi = async (path, method, body) => {
  const r = await fetch(`${TOXI_URL}${path}`, { method, headers: { "content-type": "application/json" }, body: body ? JSON.stringify(body) : undefined });
  if (!r.ok && r.status !== 404) throw new Error(`toxiproxy ${method} ${path}: ${r.status} ${await r.text()} (make test-infra-up && make toxiproxy)`);
  return r.status === 404 ? null : r.json().catch(() => null);
};
const clearToxic = () => toxi(`/proxies/${SLOW_PROXY}/toxics/s13_latency`, "DELETE").catch(() => undefined);

// ---- metrics: the router's scatter metrics + the driver's own ----------------------------------------------------------
const registry = new Registry();
const mGathers = new Counter({ name: "ep_s13_gathers_total", help: "S13 scatter-gathers by result (complete | partial | error).", labelNames: ["result"], registers: [registry] });
const mRun = new Gauge({ name: "ep_s13_run_active", help: "1 while an S13 run measures.", labelNames: ["scenario", "shards"], registers: [registry] });
async function flush() {
  if (!TEXTFILE) return;
  try { writeFileSync(`${TEXTFILE}.tmp`, await registry.metrics()); renameSync(`${TEXTFILE}.tmp`, TEXTFILE); } catch { /* best effort */ }
}

// ---- the router on a stub directory: exactly N shards -------------------------------------------------------------
const shards = ORDER.slice(0, N).map((s) => ({ shardId: s.id, dsnTxn: `postgres://${PG_HOST}:${s.port}/eventpulse`, dsnSession: `postgres://${PG_HOST}:${s.port}/eventpulse`, dsnReplica: null, weight: 1, state: "active" }));
const stubDirectory = {
  loadMap: async () => ({ epoch: 1, shards, placements: [], overrides: [] }),
  epoch: async () => 1,
  tenant: async () => ({ placement: null, override: null, epoch: 1 }),
};
const credentials = `postgres://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${PG_HOST}:5432/eventpulse`;

const result = { testid: `s13-${SCENARIO}-k${N}-n${REP}`, phase: "scatter", scenario: SCENARIO, shards: N, shard_ids: shards.map((s) => s.shardId).join(" "), slow_shard: toxic ? SLOW_ID : null, rep: REP, concurrency: CONCURRENCY, mode, timeout_ms: timeoutMs };
let verdict = "ok", router, flushTimer;
try {
  await clearToxic();
  router = await new ShardRouter({ directory: stubDirectory, service: "s13-driver", credentialsFrom: credentials, pollMs: 0, poolMax: CONCURRENCY * 2, registry }).start();
  if (router.shards().length !== N) throw new Error(`router sees ${router.shards().length} shards, expected ${N}`);
  // every shard reachable through its proxy before anything is measured
  for (const s of shards) await router.pool(s.shardId, "txn").query("SELECT 1");
  if (toxic) await toxi(`/proxies/${SLOW_PROXY}/toxics`, "POST", { name: "s13_latency", type: "latency", stream: "downstream", toxicity: 1, attributes: toxic });
  flushTimer = setInterval(() => void flush(), 1000);

  const SQL = "SELECT pg_sleep(CASE WHEN random() < $1 THEN $2::float8 ELSE 0 END), count(*)::int AS n FROM tenants";
  const params = [tail ? TAIL_P : 0, TAIL_MS / 1000];
  const gather = [], perShard = new Map(shards.map((s) => [s.shardId, []]));
  let complete = 0, partial = 0, errors = 0, measuring = false, stop = false;
  const worker = async () => {
    while (!stop) {
      const t = performance.now();
      try {
        const r = await router.scatter(SQL, params, { perShardTimeoutMs: timeoutMs, mode });
        const ms = performance.now() - t;
        mGathers.labels(r.partial ? "partial" : "complete").inc();
        if (!measuring) continue;
        gather.push(ms);
        if (r.partial) partial++; else complete++;
        for (const s of r.shards) if (s.ok) perShard.get(s.id).push(s.ms);
      } catch (e) {
        mGathers.labels("error").inc();
        if (!measuring) continue;
        gather.push(performance.now() - t);
        errors++;
        if (!(e instanceof ScatterError)) { log(`scatter error: ${e.message}`); await sleep(50); }
      }
    }
  };
  const workers = Array.from({ length: CONCURRENCY }, worker);
  await sleep(WARM_S * 1000);
  measuring = true;
  mRun.labels(SCENARIO, String(N)).set(1);
  await sleep(DURATION_S * 1000);
  measuring = false;
  stop = true;
  await Promise.all(workers);
  mRun.labels(SCENARIO, String(N)).set(0);
  await flush();

  const q = (a, p) => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(p * s.length))]; };
  const total = gather.length;
  const shardP99 = Object.fromEntries([...perShard].map(([id, a]) => [id, q(a, 0.99)]));
  const healthy = shards.map((s) => s.shardId).filter((id) => !(toxic && id === SLOW_ID));
  const worstShardP99 = Math.max(...Object.values(shardP99).map((v) => v ?? 0));
  Object.assign(result, {
    gathers: total, gathers_per_s: r2(total / DURATION_S), complete, partial, errors,
    partial_frac: total ? r2((partial / total) * 100) / 100 : null, error_frac: total ? r2((errors / total) * 100) / 100 : null,
    gather_p50_ms: r2(q(gather, 0.5)), gather_p95_ms: r2(q(gather, 0.95)), gather_p99_ms: r2(q(gather, 0.99)), gather_p999_ms: r2(q(gather, 0.999)), gather_max_ms: r2(Math.max(...gather)),
    slow_frac: total ? r2((gather.filter((x) => x >= TAIL_MS / 2).length / total) * 10000) / 10000 : null,
    expected_slow_frac: tail ? r2((1 - (1 - TAIL_P) ** N) * 10000) / 10000 : null,
    worst_shard_p99_ms: worstShardP99, healthy_shards_p99_max_ms: healthy.length ? Math.max(...healthy.map((id) => shardP99[id] ?? 0)) : null,
    slow_shard_p50_ms: toxic ? q(perShard.get(SLOW_ID), 0.5) : null, slow_shard_p99_ms: toxic ? q(perShard.get(SLOW_ID), 0.99) : null,
    gather_over_worst_shard_p99: worstShardP99 > 0 ? r2(q(gather, 0.99) / worstShardP99) : null,
  });
  for (const s of ["s1", "s2", "s3", "s4"]) result[`p99_ms_${s}`] = s in shardP99 ? shardP99[s] : null;
  if (SCENARIO === "baseline" || SCENARIO === "tail" || SCENARIO === "slow") if (errors + partial > 0) verdict = "UNEXPECTED_PARTIAL";
} catch (e) {
  verdict = "DRIVER_ERROR";
  result.error = String(e.message).slice(0, 200);
  log(`error: ${e.stack}`);
} finally {
  clearInterval(flushTimer);
  await clearToxic();
  await router?.stop().catch(() => undefined);
}
result.verdict = verdict;
const KEYS = ["testid", "phase", "scenario", "shards", "shard_ids", "slow_shard", "rep", "concurrency", "mode", "timeout_ms", "gathers", "gathers_per_s",
  "complete", "partial", "errors", "partial_frac", "error_frac", "gather_p50_ms", "gather_p95_ms", "gather_p99_ms", "gather_p999_ms", "gather_max_ms",
  "slow_frac", "expected_slow_frac", "worst_shard_p99_ms", "healthy_shards_p99_max_ms", "slow_shard_p50_ms", "slow_shard_p99_ms",
  "gather_over_worst_shard_p99", "p99_ms_s1", "p99_ms_s2", "p99_ms_s3", "p99_ms_s4", "error", "verdict"];
const line = JSON.stringify(Object.fromEntries(KEYS.map((k) => [k, result[k] ?? null])));
if (OUT) writeFileSync(OUT, `${line}\n`);
process.stdout.write(`${line}\n`);
process.exit(verdict === "DRIVER_ERROR" ? 1 : 0);
