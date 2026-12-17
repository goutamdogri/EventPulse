// S12 Stale shard map and control-plane failure: one run = several real ShardRouters, a map change or a directory
// outage, and what the routers do about it.
//
//   node driver.mjs --variant <v> --rep <n> --out <result.json>
//
// Every router reaches the directory through a small TCP proxy inside this process (127.0.0.1:PROXY_PORT ->
// PgBouncer), so "the directory is down" is a cut of that proxy: `refuse` (the port closes, connections reset) or `hang`
// (connections stay open and nothing comes back, like a network partition). The shards are reached directly.
// Routers: WRITERS routers each write the moving tenant (T) and a neighbour tenant (N) in a loop; OBSERVERS routers
// only hold the map (they show pure propagation: no write ever tells them about a change). All poll every POLL_MS.
// Map changes reach routers as config.changed events read from Kafka by this driver (the real outbox -> relay ->
// Kafka path), handed to router.onEvent after EVENT_DELAY_MS, or not at all.
// The map change is a tenant move of T from shard FROM to TO the way the migrator's cutover does it: a `freezing`
// fence on FROM (writes get EP002 and wait), the directory flip (placement -> TO, epoch + 1, config.changed), then a
// `moved` fence on FROM (EP001: the router refreshes and retries on TO). No data is copied: the copy is S8's subject.
//
// Variants (the change at WARM_S):
//   event              move; events delivered as they arrive
//   event-delay        move; events delivered EVENT_DELAY_MS (2000) late
//   poll-only          move; events lost: routers learn by poll (POLL_MS) or, writers only, from the fence
//   poll-only-nofence  move without fences; events lost: stale writers keep writing to FROM until their poll
//   down               no change; the directory refuses connections for DOWN_S
//   down-hang          no change; the directory hangs for DOWN_S
//   flip-then-down     move, then at once the directory refuses for DOWN_S: the event arrives but nobody can reload
// During the down variants a router tries to place a new tenant every second (tenant creation).
// Env: POSTGRES_USER / POSTGRES_PASSWORD, PGB_HOST (localhost:6432), SCHEMA_REGISTRY_URL, KAFKA_BROKERS, FROM (s2),
//      TO (s3), WRITERS (4), OBSERVERS (2), POLL_MS (5000), EVENT_DELAY_MS (2000), WARM_S (10), DOWN_S (20), RUN_S (40),
//      WRITE_PAUSE_MS (20), NEIGHBOUR_PAUSE_MS (50), PROXY_PORT (16432), TEXTFILE.
import net from "node:net";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { renameSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, "../../../..");
const SR = resolve(REPO, "packages/shard-router");
const req = createRequire(resolve(SR, "package.json"));
const { Registry, Counter, Gauge } = await import(pathToFileURL(req.resolve("@prometheus-io/client")).href);
const { ShardRouter, openDirectory, NOOP } = await import(pathToFileURL(resolve(SR, "dist/index.js")).href);
const OUTBOX = req.resolve("@eventpulse/outbox");
const { ConfigChangedSerde, TOPIC_CONFIG_CHANGED } = await import(pathToFileURL(OUTBOX).href);
const { RegistryClient } = await import(pathToFileURL(createRequire(OUTBOX).resolve("@eventpulse/schema")).href);
const { createKafka, loadKafkaClientConfig } = await import(pathToFileURL(resolve(REPO, "packages/kafka-config/dist/index.js")).href);

// ---- arguments and settings ----------------------------------------------------------------------------------------
const VARIANTS = ["event", "event-delay", "poll-only", "poll-only-nofence", "down", "down-hang", "flip-then-down"];
const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const VARIANT = arg("variant", "event"), REP = Number(arg("rep", 1)), OUT = arg("out", "");
if (!VARIANTS.includes(VARIANT)) throw new Error(`unknown variant ${VARIANT} (${VARIANTS.join(" | ")})`);
const E = process.env, num = (k, d) => Number(E[k] ?? d);
const FROM = E.FROM ?? "s2", TO = E.TO ?? "s3";
const WRITERS = num("WRITERS", 4), OBSERVERS = num("OBSERVERS", 2), POLL_MS = num("POLL_MS", 5000);
const EVENT_DELAY_MS = VARIANT === "event-delay" ? num("EVENT_DELAY_MS", 2000) : 0;
const WARM_S = num("WARM_S", 10), DOWN_S = num("DOWN_S", 20), RUN_S = num("RUN_S", 40);
const WRITE_PAUSE_MS = num("WRITE_PAUSE_MS", 20), NEIGHBOUR_PAUSE_MS = num("NEIGHBOUR_PAUSE_MS", 50), PROXY_PORT = num("PROXY_PORT", 16432);
const TEXTFILE = E.TEXTFILE ?? "";
const MOVES = !["down", "down-hang"].includes(VARIANT);
const FENCES = VARIANT !== "poll-only-nofence";
const EVENTS = ["event", "event-delay", "flip-then-down"].includes(VARIANT);
const OUTAGE = VARIANT === "down-hang" ? "hang" : ["down", "flip-then-down"].includes(VARIANT) ? "refuse" : null;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (s) => process.stderr.write(`[s12 driver ${new Date().toISOString().slice(11, 19)}] ${s}\n`);
const r1 = (x) => (x === null || x === undefined || !Number.isFinite(x) ? null : Math.round(x * 10) / 10);

const user = E.POSTGRES_USER, pass = E.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error("POSTGRES_USER / POSTGRES_PASSWORD missing (source infra/compose/.env)");
const [PGB_HOSTNAME, PGB_PORT] = (E.PGB_HOST ?? "localhost:6432").split(":");
const url = (hostport, db) => `postgres://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${hostport}/${db}`;
const CORE_URL = url(`${PGB_HOSTNAME}:${PGB_PORT}`, E.CORE_DB ?? "eventpulse");
const DIR_DIRECT = url(`${PGB_HOSTNAME}:${PGB_PORT}`, E.DIRECTORY_DB ?? "directory");
const DIR_PROXIED = url(`127.0.0.1:${PROXY_PORT}`, E.DIRECTORY_DB ?? "directory");

// ---- the directory proxy ------------------------------------------------------------------------------------------
const proxy = (() => {
  const conns = new Set();
  let mode = "up";
  const server = net.createServer((client) => {
    client.on("error", () => undefined);
    if (mode === "hang") { client.pause(); conns.add({ client, up: null }); return; }
    const up = net.connect(Number(PGB_PORT), PGB_HOSTNAME);
    const c = { client, up };
    conns.add(c);
    client.pipe(up); up.pipe(client);
    const end = () => { conns.delete(c); client.destroy(); up.destroy(); };
    up.on("error", end); client.on("close", end); up.on("close", end);
  });
  const listen = () => new Promise((ok, fail) => { server.once("error", fail); server.listen(PROXY_PORT, "127.0.0.1", () => { server.off("error", fail); ok(); }); });
  return {
    listen,
    get mode() { return mode; },
    async cut(how) {
      mode = how;
      if (how === "refuse") {
        await new Promise((ok) => { server.close(() => ok()); for (const c of conns) { c.client.destroy(); c.up?.destroy(); } conns.clear(); });
      } else {
        for (const c of conns) { if (c.up) { c.client.unpipe(c.up); c.up.unpipe(c.client); c.up.pause(); } c.client.pause(); }
      }
    },
    async restore() {
      const was = mode;
      mode = "up";
      if (was === "refuse") await listen();
      else { for (const c of conns) { c.client.destroy(); c.up?.destroy(); } conns.clear(); } // a healed partition: the stuck sessions are reset
    },
    async close() { for (const c of conns) { c.client.destroy(); c.up?.destroy(); } await new Promise((ok) => server.close(() => ok())); },
  };
})();

// ---- metrics (textfile; the routers add ep_shard_map_epoch, ep_shard_map_age_seconds, ep_fenced_writes_total ...) ---
const registry = new Registry();
const mWrites = new Counter({ name: "ep_s12_writes_total", help: "S12 write transactions by tenant (moving | neighbour), shard and result (ok | failed).", labelNames: ["tenant", "shard", "result"], registers: [registry] });
const mMisrouted = new Counter({ name: "ep_s12_misrouted_total", help: "S12 writes of the moving tenant committed on the old shard after the directory flip.", registers: [registry] });
const mPlace = new Counter({ name: "ep_s12_placements_total", help: "S12 new-tenant placements by result (ok | failed).", labelNames: ["result"], registers: [registry] });
const mDirUp = new Gauge({ name: "ep_s12_directory_reachable", help: "S12: 1 when the directory proxy passes traffic, 0 while it is cut.", registers: [registry] });
const mStale = new Gauge({ name: "ep_s12_stale_routers", help: "S12 routers whose map epoch is below the directory's latest change.", registers: [registry] });
const mRun = new Gauge({ name: "ep_s12_run_active", help: "1 while an S12 run is active.", labelNames: ["variant"], registers: [registry] });
async function flush() {
  if (!TEXTFILE) return;
  try { writeFileSync(`${TEXTFILE}.tmp`, await registry.metrics()); renameSync(`${TEXTFILE}.tmp`, TEXTFILE); } catch { /* best effort */ }
}
async function counterSum(name, filter = () => true) {
  const text = await registry.metrics();
  let s = 0;
  for (const line of text.split("\n")) if (line.startsWith(`${name}{`) || line.startsWith(`${name} `)) { if (filter(line)) s += Number(line.split(" ").at(-1)); }
  return s;
}

// ---- the run ------------------------------------------------------------------------------------------------------
const tag = `${REP}_${randomUUID().slice(0, 6)}`;
const T = `s12_t_${tag}`, N = `s12_n_${tag}`;
const created = [];
const result = { testid: `s12-${VARIANT}-n${REP}`, phase: "control-plane", variant: VARIANT, rep: REP, poll_ms: POLL_MS, event_delay_ms: EVENTS ? EVENT_DELAY_MS : null, writers: WRITERS, observers: OBSERVERS };
let verdict = "ok";
let directDir, routers = [], consumer, flushTimer, loops = [], running = true;
const mig = `s12_${tag}`;

async function cleanup() {
  if (!directDir) return;
  const pools = routers[0] ? [FROM, TO].map((s) => routers[0].pool(s, "txn")) : [];
  for (const p of pools) {
    for (const sql of ["DELETE FROM tenant_fence WHERE tenant_id = ANY($1)", "DELETE FROM webhook_endpoints WHERE tenant_id = ANY($1)", "DELETE FROM tenants WHERE tenant_id = ANY($1)"]) {
      const c = await p.connect().catch(() => null);
      if (!c) continue;
      try { await c.query("SET ep.fence_bypass = 'on'"); await c.query(sql, [[T, N]]); } catch { /* best effort */ } finally { await c.query("RESET ep.fence_bypass").catch(() => undefined); c.release(); }
    }
  }
  await directDir.q("DELETE FROM tenant_placement WHERE tenant_id = ANY($1)", [[T, N, ...created]]).catch(() => undefined);
}

try {
  await proxy.listen();
  mDirUp.set(1);
  const serde = new ConfigChangedSerde(new RegistryClient({ url: E.SCHEMA_REGISTRY_URL ?? "http://localhost:8081", timeoutMs: 3_000 }));
  await serde.init();
  const encode = (e) => serde.encode(e);
  directDir = openDirectory({ url: DIR_DIRECT, name: "s12-control", max: 2, topic: TOPIC_CONFIG_CHANGED, encode });

  // seed: T and N on FROM (directly in the directory: no epoch change), a tenants row for both on FROM and TO
  for (const t of [T, N]) await directDir.q("INSERT INTO tenant_placement (tenant_id, shard_id, epoch, status) VALUES ($1, $2, (SELECT epoch FROM shard_map_epoch), 'active')", [t, FROM]);

  // routers: every one with its own directory pool through the proxy, like separate service instances
  const mk = async (name) => new ShardRouter({ directory: openDirectory({ url: DIR_PROXIED, name: `s12-${name}`, max: 2, topic: TOPIC_CONFIG_CHANGED, encode }), service: `s12-${name}`, credentialsFrom: CORE_URL, pollMs: POLL_MS, poolMax: 4, registry }).start();
  for (let i = 0; i < WRITERS; i++) routers.push(await mk(`w${i}`));
  for (let i = 0; i < OBSERVERS; i++) routers.push(await mk(`o${i}`));
  const placer = await mk("placer");
  if (routers.some((r) => !r.loaded) || !placer.loaded) throw new Error("a router could not load the shard map (directory proxy -> PgBouncer)");
  for (const s of [FROM, TO]) for (const t of [T, N]) await routers[0].pool(s, "txn").query("INSERT INTO tenants (tenant_id, name) VALUES ($1, $1) ON CONFLICT DO NOTHING", [t]);
  const writers = routers.slice(0, WRITERS), observers = routers.slice(WRITERS);

  // config.changed: the real event path; arrival time of each shard_map epoch, handed to the routers (or not)
  const arrivals = new Map();
  consumer = createKafka({ ...loadKafkaClientConfig(process.env, "s12-driver"), logLevel: "error" }).consumer({ kafkaJS: { groupId: `s12-${randomUUID().slice(0, 8)}`, fromBeginning: false } });
  await consumer.connect();
  await consumer.subscribe({ topics: [TOPIC_CONFIG_CHANGED] });
  await consumer.run({
    eachMessage: async ({ message }) => {
      if (String(message.headers?.kind ?? "") !== "shard_map") return;
      const epoch = Number(String(message.headers?.version ?? ""));
      if (!Number.isFinite(epoch)) return;
      if (!arrivals.has(epoch)) arrivals.set(epoch, Date.now());
      if (!EVENTS) return;
      setTimeout(() => { for (const r of [...routers, placer]) void r.onEvent(epoch).catch(() => undefined); }, EVENT_DELAY_MS);
    },
  });
  flushTimer = setInterval(() => void flush(), 1000);
  mRun.labels(VARIANT).set(1);

  // writers: one loop per router for T, one for N; every commit recorded with the shard it landed on
  const t0 = Date.now();
  let flipAt = null, endpointSeq = 0;
  const lat = { before: [], during: [], after: [] };
  let changeAt = null, restoreAt = null;
  const window = (t) => (changeAt === null || t < changeAt ? "before" : t < changeAt + (OUTAGE ? DOWN_S : 10) * 1000 ? "during" : "after");
  const stats = { ok: 0, failed: 0, movedFailed: 0, neighbourFailed: 0, misrouted: 0 };
  let movedFirstFail = null, movedLastFail = null;
  const writeLoop = async (r, tenant, pause) => {
    while (running) {
      const start = Date.now();
      const id = `s12e_${tag}_${endpointSeq++}`;
      try {
        await r.withTenantTx(tenant, async (c, shard) => {
          await c.query("INSERT INTO webhook_endpoints (endpoint_id, tenant_id, url, secret_enc) VALUES ($1, $2, 'https://hooks.example.com/s12', '\\x00ff10'::bytea)", [id, tenant]);
          const done = Date.now();
          mWrites.labels(tenant === T ? "moving" : "neighbour", shard.shardId, "ok").inc();
          if (tenant === T && flipAt !== null && shard.shardId === FROM && done > flipAt) { stats.misrouted++; mMisrouted.inc(); }
        });
        stats.ok++;
        lat[window(start)].push(Date.now() - start);
      } catch {
        stats.failed++;
        mWrites.labels(tenant === T ? "moving" : "neighbour", "-", "failed").inc();
        if (tenant === T) { stats.movedFailed++; movedFirstFail ??= Date.now(); movedLastFail = Date.now(); } else stats.neighbourFailed++;
        await sleep(100);
      }
      await sleep(pause);
    }
  };
  for (const r of writers) loops.push(writeLoop(r, T, WRITE_PAUSE_MS), writeLoop(r, N, NEIGHBOUR_PAUSE_MS));

  // new-tenant placements (down variants): one per second, from the change until the end
  const place = { triedDown: 0, okDown: 0, failMs: [], firstOkAfterRestore: null };
  const placeLoop = async () => {
    let i = 0;
    while (running) {
      if (changeAt !== null && OUTAGE) {
        const id = `s12_new_${tag}_${i++}`, start = Date.now(), down = proxy.mode !== "up";
        try {
          await placer.placeNewTenant(id, "s12-driver");
          created.push(id); mPlace.labels("ok").inc();
          if (down) place.okDown++;
          if (!down && restoreAt !== null && place.firstOkAfterRestore === null) place.firstOkAfterRestore = Date.now() - restoreAt;
        } catch {
          mPlace.labels("failed").inc();
          if (down) place.failMs.push(Date.now() - start);
        }
        if (down) place.triedDown++;
      }
      await sleep(1000);
    }
  };
  loops.push(placeLoop());

  // the change at WARM_S
  await sleep(Math.max(0, t0 + WARM_S * 1000 - Date.now()));
  let targetEpoch = null;
  if (MOVES) {
    const from = routers[0].pool(FROM, "txn");
    if (FENCES) await from.query("INSERT INTO tenant_fence (tenant_id, state, epoch, migration_id) VALUES ($1, 'freezing', 0, $2)", [T, mig]);
    const r = await directDir.change("s12-driver", "move_tenant", { tenant_id: T, from: FROM, to: TO, migration_id: mig }, async (tx, epoch) => {
      const u = await tx.query("UPDATE tenant_placement SET shard_id = $2, epoch = $3, status = 'active', updated_at = now() WHERE tenant_id = $1 AND shard_id = $4", [T, TO, epoch, FROM]);
      return u.rowCount === 0 ? NOOP : epoch;
    });
    flipAt = Date.now();
    targetEpoch = r.epoch;
    if (VARIANT === "flip-then-down") { await proxy.cut("refuse"); mDirUp.set(0); }
    if (FENCES) await from.query("UPDATE tenant_fence SET state = 'moved', moved_to = $2, epoch = $3 WHERE tenant_id = $1", [T, TO, targetEpoch]);
    changeAt = flipAt;
    log(`moved ${T} ${FROM} -> ${TO} at epoch ${targetEpoch}${FENCES ? " (fenced)" : " (no fence)"}`);
  } else {
    await proxy.cut(OUTAGE);
    mDirUp.set(0);
    changeAt = Date.now();
    log(`directory cut (${OUTAGE})`);
  }

  // watch: convergence per router (epoch >= the move's), the map's age, restore after DOWN_S
  const converged = new Map();
  let ageMax = 0;
  while (Date.now() - t0 < RUN_S * 1000) {
    const now = Date.now();
    if (OUTAGE && proxy.mode !== "up" && now >= changeAt + DOWN_S * 1000) { await proxy.restore(); mDirUp.set(1); restoreAt = Date.now(); log("directory restored"); }
    let stale = 0;
    for (const r of routers) {
      ageMax = Math.max(ageMax, r.ageSeconds());
      if (targetEpoch !== null && !converged.has(r) && r.epoch() >= targetEpoch) converged.set(r, now - flipAt);
      if (targetEpoch !== null && r.epoch() < targetEpoch) stale++;
    }
    mStale.set(stale);
    await sleep(10);
  }
  const recovered = restoreAt === null ? null : (() => { const ok = routers.every((r) => r.ageSeconds() >= 0 && r.ageSeconds() * 1000 < Date.now() - restoreAt); return ok; })();
  running = false;
  await Promise.all(loops);
  mRun.labels(VARIANT).set(0);
  await flush();

  const p99 = (a) => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(0.99 * s.length))]; };
  const maxOf = (rs) => { const v = rs.map((r) => converged.get(r)); return v.some((x) => x === undefined) ? null : Math.max(...v); };
  const sorted = (a) => [...a].sort((x, y) => x - y);
  Object.assign(result, {
    change_epoch: targetEpoch,
    pipeline_ms: targetEpoch !== null && arrivals.has(targetEpoch) ? arrivals.get(targetEpoch) - flipAt : null,
    converge_writers_ms_max: targetEpoch === null ? null : maxOf(writers),
    converge_observers_ms_max: targetEpoch === null ? null : maxOf(observers),
    converge_observers_ms_min: targetEpoch === null ? null : (observers.map((r) => converged.get(r)).filter((x) => x !== undefined).sort((a, b) => a - b)[0] ?? null),
    routers_never_converged: targetEpoch === null ? null : routers.filter((r) => !converged.has(r)).length,
    writes_ok: stats.ok, writes_failed: stats.failed, moved_failed: stats.movedFailed, neighbour_failed: stats.neighbourFailed,
    moved_unavailable_s: movedFirstFail === null ? 0 : r1((movedLastFail - movedFirstFail) / 1000),
    misrouted: stats.misrouted,
    fenced_moved: await counterSum("ep_fenced_writes_total", (l) => /"moved"/.test(l)),
    fenced_frozen: await counterSum("ep_fenced_writes_total", (l) => /"frozen"/.test(l)),
    p99_before_ms: p99(lat.before), p99_during_ms: p99(lat.during), p99_after_ms: p99(lat.after),
    down_s: OUTAGE ? DOWN_S : null, outage: OUTAGE,
    map_age_max_s: r1(ageMax),
    placements_tried_down: OUTAGE ? place.triedDown : null, placements_ok_down: OUTAGE ? place.okDown : null,
    placement_fail_ms_p50: place.failMs.length ? sorted(place.failMs)[Math.floor(place.failMs.length / 2)] : null,
    placement_recover_ms: place.firstOkAfterRestore,
    routers_reconfirmed_after_restore: recovered === null ? null : recovered ? 1 : 0,
  });
  if (stats.neighbourFailed > 0) verdict = "NEIGHBOUR_ERRORS";
  if (FENCES && stats.misrouted > 0) verdict = "MISROUTED";
} catch (e) {
  verdict = "DRIVER_ERROR";
  result.error = String(e.message).slice(0, 200);
  log(`error: ${e.stack}`);
} finally {
  running = false;
  await Promise.all(loops).catch(() => undefined);
  clearInterval(flushTimer);
  if (proxy.mode !== "up") await proxy.restore().catch(() => undefined);
  await cleanup().catch((e) => log(`cleanup: ${e.message}`));
  await consumer?.disconnect().catch(() => undefined);
  for (const r of routers) await r.stop().catch(() => undefined);
  await proxy.close().catch(() => undefined);
  await directDir?.o.pool.end().catch(() => undefined);
}
result.verdict = verdict;
const KEYS = ["testid", "phase", "variant", "rep", "poll_ms", "event_delay_ms", "writers", "observers", "change_epoch", "pipeline_ms",
  "converge_writers_ms_max", "converge_observers_ms_max", "converge_observers_ms_min", "routers_never_converged", "writes_ok", "writes_failed",
  "moved_failed", "neighbour_failed", "moved_unavailable_s", "misrouted", "fenced_moved", "fenced_frozen", "p99_before_ms", "p99_during_ms",
  "p99_after_ms", "down_s", "outage", "map_age_max_s", "placements_tried_down", "placements_ok_down", "placement_fail_ms_p50",
  "placement_recover_ms", "routers_reconfirmed_after_restore", "error", "verdict"];
const line = JSON.stringify(Object.fromEntries(KEYS.map((k) => [k, result[k] ?? null])));
if (OUT) writeFileSync(OUT, `${line}\n`);
process.stdout.write(`${line}\n`);
process.exit(verdict === "DRIVER_ERROR" ? 1 : 0);
