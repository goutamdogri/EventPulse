// S8 Tenant migration under load: ONE migration of a busy tenant from SOURCE to TARGET while it keeps writing.
//
//   node driver.mjs --variant <name> --rep <n> --out <result.json> [--log <migrator log prefix>]
//
// What one run does:
//   1. Seeds a busy tenant s8_<variant>_<rep>_<rand> on SOURCE (SEED_ROWS alert_transitions + one row in every other
//      tenant table, written straight into the directory and the shard like tests/migration's harness), and two
//      neighbour tenants (one on SOURCE, one on TARGET).
//   2. Starts writers through real ShardRouters (packages/shard-router): BUSY_WRITERS routers that follow the map
//      (poll 1 s), one STALE router that never polls (it only learns the new placement from an EP001 fence error),
//      and one writer per neighbour. Each write transaction inserts an alert_transition with its own seq, every 3rd
//      also updates tenant_config, every 5th deletes one of the writer's earlier rows. A write counts only after COMMIT.
//   3. After PRE_S plans the migration (MigrationStore.plan) and starts services/tenant-migrator (MIGRATOR_ONLY = this
//      migration) with the variant's env. Crash variants start it with FAULTS=migrator:<point>: it SIGKILLs itself at
//      that point; the driver restarts it RESTART_MS later without the fault, and it must finish from the directory.
//   4. Waits for DONE / ABORTED (or, capture-off, for DUAL_WRITE in sync), keeps writing POST_S, stops the writers.
//   5. Checks: every committed live seq of the busy tenant is on TARGET once (lost / duplicated / extra), writes that
//      committed on SOURCE after the flip (misrouted), writes per shard per writer, fenced errors, p99 per writer
//      group and phase (before / during / after), state durations from migration_transitions, freeze_ms.
//   6. Cleans up: migrator stopped, the run's tenants deleted on every shard and in the directory.
//
// Variants:  full | throttled (MIGRATION_ROWS_PER_S) | no-fencing (MIGRATION_FENCING=off) | capture-off
//            (MIGRATION_CAPTURE=off + MIGRATION_HOLD_AT=DUAL_WRITE: the target is diffed against the source, then aborted)
//            | crash-<point> (point = after-capture-before-state, mid-copy-batch, mid-catchup, mid-verify,
//            after-freeze-before-drain, after-directory-flip-before-moved-fence, mid-cleanup)
// Env: POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env), PGB_HOST (localhost:6432), CORE_DB (eventpulse),
//      DIRECTORY_DB (directory), SOURCE (s1), TARGET (s2), SEED_ROWS (200000), BUSY_WRITERS (3), WRITER_PAUSE_MS (5),
//      STALE_PAUSE_MS (10), NEIGHBOUR_PAUSE_MS (10), PRE_S (10), POST_S (10), TIMEOUT_S (240), ROWS_PER_S (5000, the
//      throttled variant), SAFETY_MS (5000), RESTART_MS (1000), MIGRATOR_PORT (8100), TEXTFILE (prom textfile path).
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { createWriteStream, writeFileSync, renameSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, "../../../..");
const SR = resolve(REPO, "packages/shard-router");
const req = createRequire(resolve(SR, "package.json"));
const { Registry, Counter, Gauge } = await import(pathToFileURL(req.resolve("@prometheus-io/client")).href); // what the router registers with
const { MigrationStore, ShardRouter, TENANT_TABLES, newMigrationId, openDirectory } = await import(pathToFileURL(resolve(SR, "dist/index.js")).href);

// ---- arguments and settings ----------------------------------------------------------------------------------------
const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const VARIANT = arg("variant", "full");
const REP = Number(arg("rep", 1));
const OUT = arg("out", "");
const LOGP = arg("log", "");
const E = process.env;
const num = (k, d) => Number(E[k] ?? d);
const SOURCE = E.SOURCE ?? "s1", TARGET = E.TARGET ?? "s2";
const SEED_ROWS = num("SEED_ROWS", 200_000), BUSY_WRITERS = num("BUSY_WRITERS", 3);
const WRITER_PAUSE_MS = num("WRITER_PAUSE_MS", 5), STALE_PAUSE_MS = num("STALE_PAUSE_MS", 10), NEIGHBOUR_PAUSE_MS = num("NEIGHBOUR_PAUSE_MS", 10);
const PRE_S = num("PRE_S", 10), POST_S = num("POST_S", 10), TIMEOUT_S = num("TIMEOUT_S", 240);
const ROWS_PER_S = num("ROWS_PER_S", 5000), SAFETY_MS = num("SAFETY_MS", 5000), RESTART_MS = num("RESTART_MS", 1000);
const PORT = num("MIGRATOR_PORT", 8100);
const TEXTFILE = E.TEXTFILE ?? "";
const CRASH_POINTS = ["after-capture-before-state", "mid-copy-batch", "mid-catchup", "mid-verify", "after-freeze-before-drain", "after-directory-flip-before-moved-fence", "mid-cleanup"];

const variantEnv = (() => {
  if (VARIANT === "full") return {};
  if (VARIANT === "throttled") return { MIGRATION_ROWS_PER_S: String(ROWS_PER_S) };
  if (VARIANT === "no-fencing") return { MIGRATION_FENCING: "off" };
  if (VARIANT === "capture-off") return { MIGRATION_CAPTURE: "off", MIGRATION_HOLD_AT: "DUAL_WRITE" };
  const p = VARIANT.replace(/^crash-/, "");
  if (VARIANT.startsWith("crash-") && CRASH_POINTS.includes(p)) return { DEBUG_FAULTS: "true", FAULTS: `migrator:${p}` };
  throw new Error(`unknown variant ${VARIANT}`);
})();
const CRASH = VARIANT.startsWith("crash-");

const user = E.POSTGRES_USER, pass = E.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error("POSTGRES_USER / POSTGRES_PASSWORD missing (source infra/compose/.env)");
const PGB = E.PGB_HOST ?? "localhost:6432";
const url = (db) => `postgres://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${PGB}/${db}`;
const CORE_URL = url(E.CORE_DB ?? "eventpulse"), DIR_URL = url(E.DIRECTORY_DB ?? "directory");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (s) => process.stderr.write(`[s8 driver ${new Date().toISOString().slice(11, 19)}] ${s}\n`);

// ---- metrics (prom textfile, also the routers' own ep_fenced_writes_total / ep_shard_tx_duration_seconds) ----------
const registry = new Registry();
const mWrites = new Counter({ name: "ep_s8_writes_total", help: "S8 committed write transactions by writer group and shard.", labelNames: ["group", "shard"], registers: [registry] });
const mErrors = new Counter({ name: "ep_s8_write_errors_total", help: "S8 write transactions that failed after the router's retries, by writer group.", labelNames: ["group"], registers: [registry] });
const mP99 = new Gauge({ name: "ep_s8_write_p99_ms", help: "S8 write latency p99 over the last 5 s, by writer group.", labelNames: ["group"], registers: [registry] });
const mState = new Gauge({ name: "ep_s8_migration_state", help: "S8: 1 for the migration's current state.", labelNames: ["variant", "state"], registers: [registry] });
const mRun = new Gauge({ name: "ep_s8_run_active", help: "1 while an S8 run is writing.", labelNames: ["variant", "rep"], registers: [registry] });
async function flushTextfile() {
  if (!TEXTFILE) return;
  try { writeFileSync(`${TEXTFILE}.tmp`, await registry.metrics()); renameSync(`${TEXTFILE}.tmp`, TEXTFILE); } catch { /* best effort */ }
}

// ---- directory, routers, seeding -----------------------------------------------------------------------------------
const dir = openDirectory({ url: DIR_URL, name: "s8-driver", max: 4 });
const store = new MigrationStore(dir);
const mkRouter = async (name, pollMs) => { const r = new ShardRouter({ directory: dir, service: `s8-${name}`, credentialsFrom: CORE_URL, pollMs, poolMax: 4, registry }); await r.start(); return r; };
const admin = await mkRouter("admin", 1000);
const pool = (shard) => admin.pool(shard, "txn");
const ulid = () => newMigrationId().slice(2);
const tag = `${VARIANT.replace(/[^a-z]/g, "")}_${REP}_${randomUUID().slice(0, 6)}`;
const BUSY = `s8_${tag}`, NB_SRC = `s8n_src_${tag}`, NB_DST = `s8n_dst_${tag}`;
const tenants = [BUSY, NB_SRC, NB_DST];

async function seedTenant(t, shard, rows) {
  await dir.q("INSERT INTO tenant_placement (tenant_id, shard_id, epoch, status) VALUES ($1, $2, (SELECT epoch FROM shard_map_epoch), 'active')", [t, shard]);
  const p = pool(shard), ep = `e_${ulid()}`, rule = `r_${ulid()}`, action = `a_${ulid()}`;
  await p.query("INSERT INTO tenants (tenant_id, name) VALUES ($1, $1)", [t]);
  await p.query(`INSERT INTO tenant_config (tenant_id, config, version) VALUES ($1, '{"retention_days": 30}', 1)`, [t]);
  await p.query("INSERT INTO tenant_limits (tenant_id, rate_per_s, burst, max_payload_bytes) VALUES ($1, 12.5, 20, 4096)", [t]);
  await p.query("INSERT INTO webhook_endpoints (endpoint_id, tenant_id, url, secret_enc) VALUES ($1, $2, 'https://hooks.example.com/s8', '\\x00ff10'::bytea)", [ep, t]);
  await p.query("INSERT INTO api_keys (key_hash, tenant_id, label) VALUES ($1, $2, 's8')", [randomUUID().replace(/-/g, "").padEnd(64, "a"), t]);
  await p.query(`INSERT INTO rules (rule_id, tenant_id, endpoint_id, definition) VALUES ($1, $2, $3, '{"name": "s8", "window": "1m"}')`, [rule, t, ep]);
  await p.query("INSERT INTO alerts (rule_id, tenant_id, state, alert_id, rule_version, last_window_start) VALUES ($1, $2, 'FIRING', 'a1', 1, now())", [rule, t]);
  await p.query(`INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
     SELECT $1, 'a1', g, 'PENDING', $2, timestamptz '2026-12-01 00:00:00+00' + g * interval '1 minute', timestamptz '2026-12-01 00:01:00+00' + g * interval '1 minute', g * 1.5, 100, 'seed'
       FROM generate_series(1, $3::int) g`, [rule, t, rows]);
  await p.query(`INSERT INTO actions (action_id, idempotency_key, tenant_id, rule_id, alert_id, transition, endpoint_id, payload) VALUES ($1, $2, $3, $4, 'a1', 'FIRING', $5, '{"x": 1}')`, [action, `k_${t}`, t, rule, ep]);
  await p.query("INSERT INTO action_log (idempotency_key, window_start, action_id, endpoint_id, tenant_id, status) VALUES ($1, now(), $2, $3, $4, 'delivered')", [`k_${t}`, action, ep, t]);
  await p.query("INSERT INTO endpoint_breaker_state (endpoint_id, instance, tenant_id, state, cooldown_ms) VALUES ($1, 'n1', $2, 'closed', 1000)", [ep, t]);
  await p.query("INSERT INTO webhook_security_audit (tenant_id, endpoint_id, stage, url, resolved_ips, reason) VALUES ($1, $2, 'register', 'https://x', ARRAY['10.0.0.1'], 'private')", [t, ep]);
}

// ---- writers --------------------------------------------------------------------------------------------------------
let phase = "before"; // before | during | after
const writers = [];
function writer(group, router, tenant, seqBase, pauseMs) {
  const w = { group, tenant, live: new Set(), commits: [], errors: 0, lastError: "", lat: { before: [], during: [], after: [] }, recent: [], running: true };
  let seq = seqBase;
  w.loop = (async () => {
    while (w.running) {
      const t0 = performance.now();
      try {
        const done = await router.withTenantTx(tenant, async (c, shard) => {
          const mySeq = ++seq;
          let victim = null;
          await c.query(
            `INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
             SELECT rule_id, 'w', $2::int, 'FIRING', $1, timestamptz '2026-12-02 00:00:00+00', timestamptz '2026-12-02 00:01:00+00', $2::int, 1, 'writer' FROM rules WHERE tenant_id = $1 LIMIT 1`,
            [tenant, mySeq]);
          if (mySeq % 3 === 0) await c.query("UPDATE tenant_config SET version = version + 1 WHERE tenant_id = $1", [tenant]);
          if (mySeq % 5 === 0 && w.live.size > 3) {
            const live = [...w.live];
            victim = live[Math.floor(live.length / 2)];
            await c.query("DELETE FROM alert_transitions WHERE tenant_id = $1 AND alert_id = 'w' AND seq = $2", [tenant, victim]);
          }
          return { mySeq, victim, shard: shard.shardId };
        });
        const ms = performance.now() - t0;
        w.live.add(done.mySeq);
        if (done.victim !== null) w.live.delete(done.victim);
        w.commits.push({ seq: done.mySeq, shard: done.shard, at: Date.now() });
        w.lat[phase].push(ms);
        w.recent.push([Date.now(), ms]);
        mWrites.labels(group, done.shard).inc();
      } catch (e) {
        w.errors++;
        w.lastError = String(e.message).slice(0, 200);
        mErrors.labels(group).inc();
      }
      if (pauseMs) await sleep(pauseMs);
    }
  })();
  writers.push(w);
  return w;
}
const pct = (xs, q) => { if (!xs.length) return null; const s = [...xs].sort((a, b) => a - b); return Math.round(s[Math.min(s.length - 1, Math.floor(s.length * q))] * 10) / 10; };

// ---- the migrator process ------------------------------------------------------------------------------------------
let proc = null, starts = 0, crashes = 0;
function startMigrator(migrationId, withFaults) {
  starts++;
  const env = {
    ...process.env, DATABASE_URL: CORE_URL, DIRECTORY_URL: DIR_URL, PORT: String(PORT), MIGRATOR_ONLY: migrationId,
    REBALANCER: "off", HOT_DETECT: "off", MIGRATOR_CONCURRENCY: "1",
    MIGRATION_POLL_MS: "100", MIGRATION_LEASE_MS: "3000", MIGRATION_RETRY_MS: "500", MIGRATION_BATCH: "500",
    CATCHUP_MAX_ROWS: "50", CATCHUP_STABLE_MS: "500", CUTOVER_MAX_FREEZE_MS: "3000", VERIFY_MAX_RETRIES: "3",
    MIGRATION_SAFETY_PERIOD_MS: String(SAFETY_MS), LOG_ENABLED: "true", DEBUG_FAULTS: "false",
    ...(CRASH && !withFaults ? {} : variantEnv), // a crash variant's restart runs without the fault
  };
  if (!withFaults) delete env.FAULTS;
  const p = spawn(process.execPath, ["--env-file-if-exists=.env", "dist/main.js"], { cwd: resolve(REPO, "services/tenant-migrator"), env, stdio: ["ignore", "pipe", "pipe"] });
  if (LOGP) { const f = createWriteStream(`${LOGP}.migrator-${starts}.log`); p.stdout.pipe(f); p.stderr.pipe(f); } else { p.stdout.resume(); p.stderr.resume(); }
  p.exitInfo = new Promise((r) => p.on("exit", (code, sig) => r({ code, sig })));
  proc = p;
  return p;
}
async function stopMigrator() {
  if (!proc || proc.exitCode !== null || proc.signalCode !== null) return;
  proc.kill("SIGTERM");
  await Promise.race([proc.exitInfo, sleep(5000)]);
  if (proc.exitCode === null && proc.signalCode === null) proc.kill("SIGKILL");
}

// ---- cleanup --------------------------------------------------------------------------------------------------------
let migrationId = null;
async function cleanup() {
  await stopMigrator();
  if (migrationId) await dir.q("UPDATE tenant_migrations SET state = 'ABORTED', error = coalesce(error, 's8 cleanup') WHERE migration_id = $1 AND state NOT IN ('DONE', 'ABORTED')", [migrationId]).catch(() => undefined);
  for (const s of [SOURCE, TARGET]) {
    const p = pool(s);
    for (const t of [...TENANT_TABLES].reverse()) await p.query(`DELETE FROM ${t.table} WHERE tenant_id = ANY($1)`, [tenants]).catch(() => undefined);
    for (const t of ["migration_capture", "migration_changelog", "tenant_fence"]) await p.query(`DELETE FROM ${t} WHERE tenant_id = ANY($1)`, [tenants]).catch(() => undefined);
  }
  await dir.q("DELETE FROM tenant_placement WHERE tenant_id = ANY($1)", [tenants]).catch(() => undefined);
}

// ---- the run --------------------------------------------------------------------------------------------------------
const result = { testid: `s8-${VARIANT}-n${REP}`, phase: "migration", variant: VARIANT, rep: REP, seed_rows: SEED_ROWS, source: SOURCE, target: TARGET };
let verdict = "ok";
const t00 = Date.now();
let metricsTimer;
try {
  if (!TENANT_TABLES.length) throw new Error("tenant table registry empty");
  log(`${result.testid}: seeding ${BUSY} (${SEED_ROWS} rows) on ${SOURCE}, neighbours on ${SOURCE} / ${TARGET}`);
  const ts = Date.now();
  await seedTenant(BUSY, SOURCE, SEED_ROWS);
  await seedTenant(NB_SRC, SOURCE, 1000);
  await seedTenant(NB_DST, TARGET, 1000);
  result.seed_s = (Date.now() - ts) / 1000;
  await admin.refresh("manual");

  const followers = [];
  for (let i = 0; i < BUSY_WRITERS; i++) followers.push(await mkRouter(`busy${i}`, 1000));
  const stale = await mkRouter("stale", 0); // never polls: learns the move only from a fence error
  const nbRouter = await mkRouter("neighbours", 1000);
  followers.forEach((r, i) => writer("busy", r, BUSY, 1_000_000 * (i + 1), WRITER_PAUSE_MS));
  const staleW = writer("stale", stale, BUSY, 9_000_000, STALE_PAUSE_MS);
  writer("neighbour_source", nbRouter, NB_SRC, 1_000_000, NEIGHBOUR_PAUSE_MS);
  writer("neighbour_target", nbRouter, NB_DST, 1_000_000, NEIGHBOUR_PAUSE_MS);
  mRun.labels(VARIANT, String(REP)).set(1);
  metricsTimer = setInterval(() => {
    const cut = Date.now() - 5000;
    for (const g of new Set(writers.map((w) => w.group))) {
      const xs = [];
      for (const w of writers.filter((x) => x.group === g)) { w.recent = w.recent.filter(([t]) => t >= cut); xs.push(...w.recent.map(([, ms]) => ms)); }
      mP99.labels(g).set(pct(xs, 0.99) ?? 0);
    }
    void flushTextfile();
  }, 1000);

  await sleep(PRE_S * 1000);
  phase = "during";
  const m0 = await store.plan({ tenantId: BUSY, targetShard: TARGET, createdBy: "s8-driver" });
  migrationId = m0.migrationId;
  result.migration_id = migrationId;
  const tPlan = Date.now();
  log(`planned ${migrationId}; starting the migrator (${JSON.stringify(variantEnv)})`);
  startMigrator(migrationId, true);

  // follow the migration; restart the migrator after a crash (once, without the fault)
  const until = tPlan + TIMEOUT_S * 1000;
  let m = m0, lastState = "";
  const holdDone = (x) => VARIANT === "capture-off" && x.state === "DUAL_WRITE" && x.progress.in_sync_at && Number(x.progress.lag ?? 0) === 0;
  for (;;) {
    m = await store.get(migrationId);
    if (m.state !== lastState) { mState.reset(); mState.labels(VARIANT, m.state).set(1); lastState = m.state; log(`state ${m.state}`); }
    if (m.state === "DONE" || m.state === "ABORTED" || holdDone(m)) break;
    if (Date.now() > until) { verdict = "TIMEOUT"; break; }
    if (proc.exitCode !== null || proc.signalCode !== null) {
      const info = await proc.exitInfo;
      crashes++;
      log(`migrator exited (${info.sig ?? info.code}) in ${m.state}; restart in ${RESTART_MS} ms`);
      if (!result.crashed_in) result.crashed_in = m.state;
      await sleep(RESTART_MS);
      startMigrator(migrationId, false);
    }
    await sleep(100);
  }
  result.migration_s = (Date.now() - tPlan) / 1000;
  result.final_state = m.state;
  result.crashes = crashes;
  result.migrator_starts = starts;
  if (CRASH && crashes === 0) verdict = "CRASH_NOT_HIT";

  // capture-off: what the target is missing, then abort
  if (VARIANT === "capture-off" && m.state === "DUAL_WRITE") {
    await sleep(1000);
    let missing = 0, extra = 0, missingTransitions = 0;
    for (const t of TENANT_TABLES) {
      const q = `SELECT to_jsonb(x)::text AS j FROM ${t.table} x WHERE tenant_id = $1`;
      const [a, b] = await Promise.all([pool(SOURCE).query(q, [BUSY]), pool(TARGET).query(q, [BUSY])]);
      const A = new Set(a.rows.map((r) => r.j)), B = new Set(b.rows.map((r) => r.j));
      const mi = [...A].filter((x) => !B.has(x)).length;
      missing += mi; extra += [...B].filter((x) => !A.has(x)).length;
      if (t.table === "alert_transitions") missingTransitions = mi;
    }
    Object.assign(result, { target_missing_rows: missing, target_extra_rows: extra, target_missing_transitions: missingTransitions });
    await store.abort(migrationId, "s8-driver", "capture-off measurement done");
    const until2 = Date.now() + 60_000;
    while ((m = await store.get(migrationId)).state !== "ABORTED" && Date.now() < until2) await sleep(200);
    result.final_state = m.state;
  }

  phase = "after";
  const flippedAt = m.progress.flipped_at ? Date.parse(m.progress.flipped_at) : null;
  await sleep(POST_S * 1000);
  for (const w of writers) w.running = false;
  await Promise.all(writers.map((w) => w.loop));
  mRun.labels(VARIANT, String(REP)).set(0);
  await flushTextfile();

  // ---- checks --------------------------------------------------------------------------------------------------
  const busyW = writers.filter((w) => w.tenant === BUSY);
  const expected = new Set(); busyW.forEach((w) => w.live.forEach((s) => expected.add(s)));
  const home = m.state === "DONE" ? TARGET : SOURCE;
  const got = (await pool(home).query("SELECT seq FROM alert_transitions WHERE tenant_id = $1 AND alert_id = 'w'", [BUSY])).rows.map((r) => Number(r.seq));
  const gotSet = new Set(got);
  const onSource = m.state === "DONE" ? (await pool(SOURCE).query("SELECT count(*)::int AS n FROM alert_transitions WHERE tenant_id = $1 AND alert_id = 'w'", [BUSY])).rows[0].n : null;
  const fence = (await pool(SOURCE).query("SELECT state, moved_to FROM tenant_fence WHERE tenant_id = $1", [BUSY])).rows[0] ?? null;
  const misrouted = flippedAt ? busyW.flatMap((w) => w.commits.filter((c) => c.shard === SOURCE && c.at > flippedAt + 50)).length : 0;
  const staleMisrouted = flippedAt ? staleW.commits.filter((c) => c.shard === SOURCE && c.at > flippedAt + 50).length : 0;
  const trans = await store.transitions(migrationId);
  const stateS = {};
  for (let i = 0; i < trans.length; i++) {
    const end = trans[i + 1] ? trans[i + 1].at : new Date(m.updatedAt);
    const s = trans[i].toState;
    stateS[s] = (stateS[s] ?? 0) + (end - trans[i].at) / 1000;
  }
  const fencedLines = (await registry.getSingleMetric("ep_fenced_writes_total")?.get())?.values ?? [];
  const fenced = (reason) => fencedLines.filter((v) => v.labels.reason === reason).reduce((n, v) => n + v.value, 0);
  const latOf = (groupRe, ph) => pct(writers.filter((w) => groupRe.test(w.group)).flatMap((w) => w.lat[ph]), 0.99);
  const maxOf = (groupRe) => Math.round(Math.max(0, ...writers.filter((w) => groupRe.test(w.group)).flatMap((w) => [...w.lat.during, ...w.lat.after])));
  const rowsCopied = Number(m.progress.rows_copied ?? 0);
  Object.assign(result, {
    lost: [...expected].filter((s) => !gotSet.has(s)).length,
    duplicated: got.length - gotSet.size,
    extra: got.filter((s) => !expected.has(s)).length,
    committed_busy: busyW.reduce((n, w) => n + w.commits.length, 0),
    misrouted_after_flip: misrouted,
    stale_misrouted: staleMisrouted,
    stale_commits_target: staleW.commits.filter((c) => c.shard === TARGET).length,
    left_on_source: onSource,
    source_fence: fence ? fence.state : "none",
    fenced_moved: fenced("moved"), fenced_frozen: fenced("frozen"), fenced_moved_read: fenced("moved_read"),
    write_errors_busy: busyW.reduce((n, w) => n + w.errors, 0),
    write_errors_neighbours: writers.filter((w) => w.tenant !== BUSY).reduce((n, w) => n + w.errors, 0),
    last_error: writers.map((w) => w.lastError).find(Boolean) ?? "",
    rows_copied: rowsCopied,
    copy_s: Math.round((stateS.COPYING ?? 0) * 100) / 100,
    rows_per_s: stateS.COPYING ? Math.round(rowsCopied / stateS.COPYING) : null,
    planned_s: round2(stateS.PLANNED), dual_write_s: round2(stateS.DUAL_WRITE), verifying_s: round2(stateS.VERIFYING),
    cutover_s: round2(stateS.CUTOVER), cleanup_s: round2(stateS.CLEANUP),
    freeze_ms: m.progress.freeze_ms ?? null,
    verify_failures: m.progress.verify_failures ?? 0,
    busy_p99_before_ms: latOf(/^busy$/, "before"), busy_p99_during_ms: latOf(/^busy$/, "during"), busy_max_ms: maxOf(/^busy$/),
    nb_src_p99_before_ms: latOf(/^neighbour_source$/, "before"), nb_src_p99_during_ms: latOf(/^neighbour_source$/, "during"),
    nb_dst_p99_before_ms: latOf(/^neighbour_target$/, "before"), nb_dst_p99_during_ms: latOf(/^neighbour_target$/, "during"),
    error: m.error ? String(m.error).slice(0, 160) : "",
  });
  if (VARIANT !== "capture-off" && m.state !== "DONE") verdict = verdict === "ok" ? "NOT_DONE" : verdict;
  result.start_epoch = Math.floor(t00 / 1000);
  result.plan_epoch = Math.floor(tPlan / 1000);
  result.flip_epoch = flippedAt ? Math.floor(flippedAt / 1000) : null;
  result.end_epoch = Math.floor(Date.now() / 1000);
  for (const r of [...followers, stale, nbRouter]) await r.stop().catch(() => undefined);
} catch (e) {
  verdict = "DRIVER_ERROR";
  result.error = String(e.message).slice(0, 200);
  log(`error: ${e.stack}`);
} finally {
  for (const w of writers) w.running = false;
  await Promise.all(writers.map((w) => w.loop)).catch(() => undefined);
  clearInterval(metricsTimer);
  await cleanup().catch((e) => log(`cleanup: ${e.message}`));
  await admin.stop().catch(() => undefined);
  await dir.o.pool.end().catch(() => undefined);
}
function round2(x) { return x === undefined ? null : Math.round(x * 100) / 100; }
result.verdict = verdict;
// one fixed column list for every run (analyze.py refuses a summary.tsv whose rows have different columns)
const KEYS = ["testid", "phase", "variant", "rep", "seed_rows", "source", "target", "seed_s", "migration_s", "final_state",
  "crashes", "crashed_in", "migrator_starts", "lost", "duplicated", "extra", "committed_busy", "misrouted_after_flip", "stale_misrouted",
  "stale_commits_target", "left_on_source", "source_fence", "fenced_moved", "fenced_frozen", "fenced_moved_read",
  "write_errors_busy", "write_errors_neighbours", "target_missing_rows", "target_extra_rows", "target_missing_transitions",
  "rows_copied", "copy_s", "rows_per_s", "planned_s", "dual_write_s", "verifying_s", "cutover_s", "cleanup_s", "freeze_ms",
  "verify_failures", "busy_p99_before_ms", "busy_p99_during_ms", "busy_max_ms", "nb_src_p99_before_ms", "nb_src_p99_during_ms",
  "nb_dst_p99_before_ms", "nb_dst_p99_during_ms", "start_epoch", "plan_epoch", "flip_epoch", "end_epoch", "migration_id",
  "last_error", "error", "verdict"];
const line = JSON.stringify(Object.fromEntries(KEYS.map((k) => [k, result[k] ?? null])));
if (OUT) writeFileSync(OUT, `${line}\n`);
process.stdout.write(`${line}\n`);
process.exit(verdict === "DRIVER_ERROR" ? 1 : 0);
