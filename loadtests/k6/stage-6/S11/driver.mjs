// S11 Skewed tenant sizes and pinning: one run = one placement of N tenants, then Zipf load over them.
//
//   node driver.mjs --variant ring|pinned --zipf <s> --rep <n> --out <result.json>
//
// 1. Tenants s11_r<rep>_000 .. are placed through the real ShardRouter.placeNewTenant (override > the hash ring over
//    the active shards, by weight). The same names are used for every variant of a repeat, so ring and pinned start
//    from the same ring positions; every repeat has new names, so a new ring placement.
// 2. variant pinned: before placing, the driver computes each tenant's expected share of the load (Zipf s, rank = its
//    number) and the ring's choice for every tenant; then, heaviest first, it pins a heavy tenant (share >= HEAVY_SHARE)
//    to the least loaded shard whenever that lowers the busiest shard's expected load (at most PIN_MAX pins). The pins
//    are real directory overrides (DirectoryStore.setOverride), written before placement, so placeNewTenant follows them.
// 3. Load: RATE transactions/s for RUN_S seconds, each for a tenant drawn from Zipf(s) (s = 0: uniform), through
//    ShardRouter.withTenantTx (a one-row read of the tenant on its shard). The router counts ep_shard_route_total and
//    ep_shard_tx_duration_seconds per shard; the driver adds its own per-shard counts and latencies.
// 4. Result: tenants and load per shard, key-count skew vs load skew (max / average), the hot shard (expected from the
//    weights vs measured), p99 per shard, pins. Then every S11 tenant, row and override is removed.
// Env: POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env), PGB_HOST (localhost:6432), SCHEMA_REGISTRY_URL (:8081), TENANTS (120), RATE (1500),
//      RUN_S (60), MEASURE_FROM_S (15), INFLIGHT (64), HEAVY_SHARE (0.02), PIN_MAX (10), TEXTFILE.
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { renameSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, "../../../..");
const SR = resolve(REPO, "packages/shard-router");
const req = createRequire(resolve(SR, "package.json"));
const { Registry, Counter, Gauge, Histogram } = await import(pathToFileURL(req.resolve("@prometheus-io/client")).href);
const { ShardRouter, openDirectory } = await import(pathToFileURL(resolve(SR, "dist/index.js")).href);
// directory changes (placements, overrides) are published as config.changed: they need the Avro encoder from the registry
const OUTBOX = req.resolve("@eventpulse/outbox");
const { ConfigChangedSerde, TOPIC_CONFIG_CHANGED } = await import(pathToFileURL(OUTBOX).href);
const { RegistryClient } = await import(pathToFileURL(createRequire(OUTBOX).resolve("@eventpulse/schema")).href);

// ---- arguments and settings ----------------------------------------------------------------------------------------
const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const VARIANT = arg("variant", "ring");
const ZIPF_S = Number(arg("zipf", 1.0));
const REP = Number(arg("rep", 1));
const OUT = arg("out", "");
if (!["ring", "pinned"].includes(VARIANT)) throw new Error(`unknown variant ${VARIANT} (ring | pinned)`);
const E = process.env, num = (k, d) => Number(E[k] ?? d);
const N = num("TENANTS", 120), RATE = num("RATE", 1500), RUN_S = num("RUN_S", 60), MEASURE_FROM_S = num("MEASURE_FROM_S", 15);
const INFLIGHT = num("INFLIGHT", 64), HEAVY_SHARE = num("HEAVY_SHARE", 0.02), PIN_MAX = num("PIN_MAX", 10);
const TEXTFILE = E.TEXTFILE ?? "";
const SHARD_COLS = ["s1", "s2", "s3", "s4"]; // fixed result columns; shards that are not active stay empty
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (s) => process.stderr.write(`[s11 driver ${new Date().toISOString().slice(11, 19)}] ${s}\n`);
const r3 = (x) => (x === null || x === undefined || !Number.isFinite(x) ? null : Math.round(x * 1000) / 1000);

const result = { testid: `s11-${VARIANT}-z${ZIPF_S}-n${REP}`, phase: "load", variant: VARIANT, zipf_s: ZIPF_S, rep: REP, tenants: N, rate: RATE };
let verdict = "ok";

// ---- the Zipf weights: tenant i (rank i + 1) gets 1 / (i + 1)^s of the load, normalised ------------------------------
const weights = (() => { const w = Array.from({ length: N }, (_, i) => 1 / (i + 1) ** ZIPF_S); const t = w.reduce((a, b) => a + b, 0); return w.map((x) => x / t); })();
const cdf = weights.reduce((acc, w, i) => { acc.push((acc[i - 1] ?? 0) + w); return acc; }, []);
const draw = () => { const u = Math.random(); let lo = 0, hi = N - 1; while (lo < hi) { const m = (lo + hi) >> 1; if (cdf[m] < u) lo = m + 1; else hi = m; } return lo; };

// ---- metrics (textfile; the router registers ep_shard_route_total, ep_shard_tenants, ep_shard_tx_duration_seconds) -
const registry = new Registry();
const mTx = new Counter({ name: "ep_s11_tx_total", help: "S11 tenant transactions by shard and result.", labelNames: ["shard", "result"], registers: [registry] });
const mLat = new Histogram({ name: "ep_s11_tx_seconds", help: "S11 tenant transaction latency by shard.", labelNames: ["shard"], buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1], registers: [registry] });
const mExpected = new Gauge({ name: "ep_s11_expected_load_share", help: "S11: the share of the load each shard should get from the Zipf weights and the placement.", labelNames: ["shard"], registers: [registry] });
const mTenants = new Gauge({ name: "ep_s11_tenants", help: "S11 tenants placed per shard.", labelNames: ["shard"], registers: [registry] });
const mPins = new Gauge({ name: "ep_s11_pins", help: "S11 overrides (pins) in this run.", registers: [registry] });
const mRun = new Gauge({ name: "ep_s11_run_active", help: "1 while an S11 run sends load.", labelNames: ["variant", "zipf"], registers: [registry] });
async function flush() {
  if (!TEXTFILE) return;
  try { writeFileSync(`${TEXTFILE}.tmp`, await registry.metrics()); renameSync(`${TEXTFILE}.tmp`, TEXTFILE); } catch { /* best effort */ }
}

// ---- directory and router --------------------------------------------------------------------------------------------
const user = E.POSTGRES_USER, pass = E.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error("POSTGRES_USER / POSTGRES_PASSWORD missing (source infra/compose/.env)");
const PGB = E.PGB_HOST ?? "localhost:6432";
const url = (db) => `postgres://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${PGB}/${db}`;
const CORE_URL = url(E.CORE_DB ?? "eventpulse"), DIR_URL = url(E.DIRECTORY_DB ?? "directory");
const tenants = Array.from({ length: N }, (_, i) => `s11_r${REP}_${String(i).padStart(3, "0")}`);
let dir, router, flushTimer;

async function cleanup() {
  if (!router) return;
  for (const s of router.shards()) await router.pool(s.shardId, "txn").query("DELETE FROM tenants WHERE tenant_id = ANY($1)", [tenants]).catch(() => undefined);
  await dir.q("DELETE FROM tenant_override WHERE tenant_id = ANY($1)", [tenants]).catch(() => undefined);
  await dir.q("DELETE FROM tenant_placement WHERE tenant_id = ANY($1)", [tenants]).catch(() => undefined);
}

try {
  const serde = new ConfigChangedSerde(new RegistryClient({ url: E.SCHEMA_REGISTRY_URL ?? "http://localhost:8081", timeoutMs: 3_000 }));
  await serde.init();
  dir = openDirectory({ url: DIR_URL, name: "s11-driver", max: 4, topic: TOPIC_CONFIG_CHANGED, encode: (e) => serde.encode(e) });
  router = await new ShardRouter({ directory: dir, service: "s11-driver", credentialsFrom: CORE_URL, pollMs: 1000, poolMax: INFLIGHT, registry }).start();
  await cleanup(); // a previous run that was killed may have left these names placed
  await router.refresh("manual");
  const active = router.shards().filter((s) => s.state === "active").map((s) => s.shardId).sort();
  if (active.length < 2) throw new Error(`need at least 2 active shards, the directory has [${active}]`);
  result.shards = active.length;
  result.active_shards = active.join(" ");
  flushTimer = setInterval(flush, 1000);

  // ---- placement: the ring's choice for everybody, then (pinned) the greedy pins -----------------------------------
  const ringOf = new Map(tenants.map((t) => [t, router.targetShardFor(t).shardId]));
  const want = new Map(ringOf);
  const pins = [];
  if (VARIANT === "pinned") {
    const load = Object.fromEntries(active.map((s) => [s, 0]));
    tenants.forEach((t, i) => { load[want.get(t)] += weights[i]; });
    for (let i = 0; i < N && pins.length < PIN_MAX && weights[i] >= HEAVY_SHARE; i++) {
      const t = tenants[i], cur = want.get(t);
      const best = active.filter((s) => s !== cur).sort((a, b) => load[a] - load[b])[0];
      const before = Math.max(...Object.values(load));
      const after = Math.max(...active.map((s) => load[s] - (s === cur ? weights[i] : 0) + (s === best ? weights[i] : 0)));
      if (after < before - 1e-9) { load[cur] -= weights[i]; load[best] += weights[i]; want.set(t, best); pins.push({ t, shard: best }); }
    }
    for (const p of pins) await dir.setOverride(p.t, p.shard, `S11 pin (zipf ${ZIPF_S})`, "s11-driver");
    await router.refresh("manual");
  }
  const t0 = Date.now();
  for (const t of tenants) {
    const { shard } = await router.placeNewTenant(t, "s11-driver");
    await router.pool(shard.shardId, "txn").query("INSERT INTO tenants (tenant_id, name) VALUES ($1, $1) ON CONFLICT DO NOTHING", [t]);
  }
  await router.refresh("manual");
  result.seed_s = r3((Date.now() - t0) / 1000);
  const placed = new Map(tenants.map((t) => [t, router.shardFor(t).shardId]));
  const misplaced = tenants.filter((t) => placed.get(t) !== want.get(t)).length;

  const tenantsOn = Object.fromEntries(active.map((s) => [s, 0]));
  const expected = Object.fromEntries(active.map((s) => [s, 0]));
  tenants.forEach((t, i) => { tenantsOn[placed.get(t)]++; expected[placed.get(t)] += weights[i]; });
  for (const s of active) { mTenants.labels(s).set(tenantsOn[s]); mExpected.labels(s).set(expected[s]); }
  mPins.set(pins.length);
  const skew = (o) => { const v = Object.values(o); const avg = v.reduce((a, b) => a + b, 0) / v.length; return avg > 0 ? Math.max(...v) / avg : null; };
  const argmax = (o) => Object.entries(o).sort((a, b) => b[1] - a[1])[0][0];
  log(`${VARIANT} zipf ${ZIPF_S}: tenants ${JSON.stringify(tenantsOn)}, expected load ${JSON.stringify(Object.fromEntries(active.map((s) => [s, r3(expected[s])])))}, pins ${pins.length}`);

  // ---- load: RATE tx/s in 10 ms ticks, at most INFLIGHT open ----------------------------------------------------------
  const counts = Object.fromEntries(active.map((s) => [s, 0]));
  const lat = Object.fromEntries(active.map((s) => [s, []]));
  let inflight = 0, errors = 0, dropped = 0, sent = 0;
  const one = async (i) => {
    const t = tenants[i], started = performance.now(), measured = Date.now() - loadStart >= MEASURE_FROM_S * 1000;
    let shard = placed.get(t);
    try {
      await router.withTenantTx(t, async (c, s) => { shard = s.shardId; await c.query("SELECT tenant_id FROM tenants WHERE tenant_id = $1", [t]); });
      const ms = performance.now() - started;
      mTx.labels(shard, "ok").inc(); mLat.labels(shard).observe(ms / 1000);
      if (measured) { counts[shard] = (counts[shard] ?? 0) + 1; (lat[shard] ??= []).push(ms); }
    } catch {
      errors++; mTx.labels(shard, "error").inc();
    } finally { inflight--; }
  };
  mRun.labels(VARIANT, String(ZIPF_S)).set(1);
  const loadStart = Date.now();
  const perTick = RATE / 100;
  let owed = 0;
  while (Date.now() - loadStart < RUN_S * 1000) {
    const tick = Date.now();
    owed += perTick;
    for (; owed >= 1; owed--) {
      if (inflight >= INFLIGHT) { dropped++; continue; }
      inflight++; sent++;
      void one(draw());
    }
    const wait = 10 - (Date.now() - tick);
    if (wait > 0) await sleep(wait);
  }
  while (inflight > 0) await sleep(20);
  mRun.labels(VARIANT, String(ZIPF_S)).set(0);
  await flush();

  const measuredS = RUN_S - MEASURE_FROM_S;
  const total = Object.values(counts).reduce((a, b) => a + b, 0);
  const p99 = (a) => { if (!a?.length) return null; const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(0.99 * s.length))]; };
  const hot = argmax(counts), expHot = argmax(expected);
  const others = active.filter((s) => s !== hot);
  Object.assign(result, {
    sent, errors, dropped, measured_tx: total, tx_per_s: r3(total / measuredS),
    pins: pins.length, pinned_tenants: pins.map((p) => `${p.t.split("_").at(-1)}->${p.shard}`).join(" "), misplaced,
    key_skew: r3(skew(tenantsOn)), expected_load_skew: r3(skew(expected)), load_skew: r3(skew(counts)),
    expected_hot_shard: expHot, hot_shard: hot, hot_shard_match: hot === expHot ? 1 : 0, hot_shard_share: r3(total ? counts[hot] / total : null),
    top_tenant_share: r3(weights[0]), top_tenant_shard: placed.get(tenants[0]),
    hot_p99_ms: r3(p99(lat[hot])), others_p99_ms_max: r3(Math.max(...others.map((s) => p99(lat[s]) ?? 0))),
  });
  for (const s of SHARD_COLS) {
    result[`tenants_${s}`] = tenantsOn[s] ?? null;
    result[`load_share_${s}`] = s in counts && total ? r3(counts[s] / total) : null;
    result[`expected_share_${s}`] = s in expected ? r3(expected[s]) : null;
    result[`p99_ms_${s}`] = s in lat ? r3(p99(lat[s])) : null;
  }
  if (errors > 0) verdict = "ERRORS";
  if (dropped > 0.01 * sent) verdict = "DROPPED";
  if (misplaced > 0) verdict = "MISPLACED";
} catch (e) {
  verdict = "DRIVER_ERROR";
  result.error = String(e.message).slice(0, 200);
  log(`error: ${e.stack}`);
} finally {
  clearInterval(flushTimer);
  await cleanup().catch((e) => log(`cleanup: ${e.message}`));
  await router?.stop().catch(() => undefined);
  await dir?.o.pool.end().catch(() => undefined);
}
result.verdict = verdict;
// one fixed column list for every run (analyze.py refuses rows with different columns)
const KEYS = ["testid", "phase", "variant", "zipf_s", "rep", "tenants", "rate", "shards", "active_shards", "seed_s", "sent", "errors", "dropped",
  "measured_tx", "tx_per_s", "pins", "pinned_tenants", "misplaced", "key_skew", "expected_load_skew", "load_skew", "expected_hot_shard",
  "hot_shard", "hot_shard_match", "hot_shard_share", "top_tenant_share", "top_tenant_shard", "hot_p99_ms", "others_p99_ms_max",
  ...SHARD_COLS.flatMap((s) => [`tenants_${s}`, `load_share_${s}`, `expected_share_${s}`, `p99_ms_${s}`]), "error", "verdict"];
const line = JSON.stringify(Object.fromEntries(KEYS.map((k) => [k, result[k] ?? null])));
if (OUT) writeFileSync(OUT, `${line}\n`);
process.stdout.write(`${line}\n`);
process.exit(verdict === "DRIVER_ERROR" ? 1 : 0);
