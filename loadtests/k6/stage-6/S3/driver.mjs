// S3 Replica lag and failover: the driver for the parts that need per-operation bookkeeping.
//
//   node driver.mjs --mode ryw-raw --delay-ms <d> --duration <s> --testid <id> --out <json>
//       write a row on the primary, wait d ms, read it on the replica: found (fresh) or not (stale). For a stale read
//       it keeps polling the replica until the row is there, so I also get "how long until it became visible".
//   node driver.mjs --mode ryw-api --consistency <strong|eventual> --duration <s> --testid <id> --out <json>
//       the same through admin-api: PUT a tenant's limits (the response carries the new version), then GET them at
//       once, by default (primary) or with ?consistency=eventual (replica if it is not too far behind). The response
//       header X-EP-Read-Source says where the read went.
//   node driver.mjs --mode writer --rate <r> --duration <s> --testid <id> --out <json>
//       open-loop inserts (r per second) through PgBouncer while run.sh fails the primary over. Every acknowledged
//       id is remembered; at the end it asks the (new) primary which acknowledged ids are missing = lost writes.
//
// Connections (env, set by run.sh): PGB_HOST / PGB_PORT = PgBouncer. Database "eventpulse" = the current primary,
// "eventpulse_ro" = the replica (both transaction pools, the same entries the services use). PGUSER / PGPASSWORD.
// admin-api: ADMIN_URL, ADMIN_API_KEY, S3_TENANT.
// While it runs it writes ep_s3_* metrics to a node_exporter textfile (--textfile) once a second.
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
const TESTID = args.testid ?? `s3-${MODE}`;
const PART = args.part ?? MODE;
const VARIANT = args.variant ?? "";
const DURATION_S = num("duration", 20);
const DELAY_MS = num("delay-ms", 0);
const CONC = num("concurrency", 4); //      ryw-raw: parallel write->read loops
const RATE = num("rate", 200); //           writer: inserts per second
const WRITERS = num("writers", 16); //      writer: connections (an insert waits; the others keep the schedule)
const CONSISTENCY = args.consistency ?? "strong";
const TEXTFILE = args.textfile ?? "";
if (!["ryw-raw", "ryw-api", "writer"].includes(MODE)) throw new Error(`unknown --mode ${MODE}`);

const pgb = (database) => ({ host: process.env.PGB_HOST, port: Number(process.env.PGB_PORT ?? 6432), database });
async function connect(database, name) {
  const c = new Client({ ...pgb(database), application_name: name });
  c.dead = false;
  c.on("error", () => { c.dead = true; }); // PgBouncer may drop us during a failover: never crash the process
  c.on("end", () => { c.dead = true; });
  await c.connect();
  return c;
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const now = () => performance.now();
const pct = (s, q) => (s.length ? s[Math.max(0, Math.min(s.length - 1, Math.ceil(q * s.length) - 1))] : null);
const r1 = (v) => (v === null || v === undefined ? "" : Math.round(v * 10) / 10);

// ---- outcome counters + live textfile ----------------------------------------------------------------------------
const counts = {};
const bump = (k, n = 1) => { counts[k] = (counts[k] ?? 0) + n; };
const gauges = {};
const L = (x = "") => `part="${PART}",variant="${VARIANT}",testid="${TESTID}"${x}`;
let window = [];
function writeTextfile() {
  if (!TEXTFILE) return;
  const w = window.sort((a, b) => a - b); window = [];
  gauges.latency_p99_ms = pct(w, 0.99) ?? 0;
  gauges.latency_max_ms = w.at(-1) ?? 0;
  const lines = ["# TYPE ep_s3_ops_total counter"];
  for (const [k, v] of Object.entries(counts)) lines.push(`ep_s3_ops_total{${L(`,outcome="${k}"`)}} ${v}`);
  for (const [k, v] of Object.entries(gauges)) lines.push(`# TYPE ep_s3_${k} gauge`, `ep_s3_${k}{${L()}} ${Number.isFinite(v) ? v : 0}`);
  writeFileSync(`${TEXTFILE}.tmp`, lines.join("\n") + "\n");
  renameSync(`${TEXTFILE}.tmp`, TEXTFILE);
}
const ticker = setInterval(writeTextfile, 1000);

// unique ids across runs and processes: milliseconds since 2026 x 1000 + a counter
let seq = 0;
const base = (Date.now() - Date.UTC(2026, 0, 1)) * 1000;
const nextId = () => base + seq++;

// ---- read your writes on the raw replica -------------------------------------------------------------------------
async function rywRaw() {
  const visible = []; // ms from the end of the write until the row was visible on the replica (stale reads only)
  const end = now() + DURATION_S * 1000;
  await Promise.all(Array.from({ length: CONC }, async (_, k) => {
    let w = await connect("eventpulse", `s3-ryw-w${k}`), r = await connect("eventpulse_ro", `s3-ryw-r${k}`);
    while (now() < end) {
      const id = nextId();
      try {
        if (w.dead) w = await connect("eventpulse", `s3-ryw-w${k}`);
        if (r.dead) r = await connect("eventpulse_ro", `s3-ryw-r${k}`);
        const t0 = now();
        await w.query("INSERT INTO s3_probe (id) VALUES ($1)", [id]); // autocommit: acknowledged = committed on the primary
        const tAck = now();
        window.push(tAck - t0);
        if (DELAY_MS > 0) await sleep(DELAY_MS);
        const found = (await r.query("SELECT 1 FROM s3_probe WHERE id = $1", [id])).rowCount === 1;
        if (found) { bump("fresh"); continue; }
        bump("stale");
        // how long until the replica shows it (poll every 2 ms, give up after 5 s)
        while (now() - tAck < 5000) {
          await sleep(2);
          if ((await r.query("SELECT 1 FROM s3_probe WHERE id = $1", [id])).rowCount === 1) { visible.push(now() - tAck); break; }
        }
        if (now() - tAck >= 5000) bump("never_visible_5s");
      } catch (e) {
        bump(`err_${e.code ?? "conn"}`);
      }
    }
    await w.end().catch(() => {}); await r.end().catch(() => {});
  }));
  const v = visible.sort((a, b) => a - b);
  const g = (k) => counts[k] ?? 0;
  const pairs = g("fresh") + g("stale");
  const errs = Object.entries(counts).filter(([k]) => k.startsWith("err_")).reduce((s, [, x]) => s + x, 0);
  return {
    delay_ms: DELAY_MS, pairs, fresh: g("fresh"), stale: g("stale"), stale_pct: r1(pairs ? (100 * g("stale")) / pairs : 0),
    visible_p50_ms: r1(pct(v, 0.5)), visible_p99_ms: r1(pct(v, 0.99)), visible_max_ms: r1(v.at(-1) ?? null),
    never_visible_5s: g("never_visible_5s"), errors: errs,
  };
}

// ---- read your writes through admin-api --------------------------------------------------------------------------
async function rywApi() {
  const url = `${process.env.ADMIN_URL}/v1/admin/tenants/${process.env.S3_TENANT}/limits`;
  const headers = { Authorization: `Bearer ${process.env.ADMIN_API_KEY}`, "content-type": "application/json" };
  const q = CONSISTENCY === "eventual" ? "?consistency=eventual" : "";
  const end = now() + DURATION_S * 1000;
  let i = 0;
  while (now() < end) {
    i++;
    const doc = { rate_per_s: 1000 + (i % 1000), burst: 2000, max_payload_bytes: 4096, max_inflight: 10000,
      action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 };
    try {
      const t0 = now();
      const put = await fetch(url, { method: "PUT", headers, body: JSON.stringify(doc) });
      if (!put.ok) { bump(`put_http_${put.status}`); await put.text(); continue; }
      const wrote = Number((await put.json()).version);
      const get = await fetch(url + q, { headers });
      if (!get.ok) { bump(`get_http_${get.status}`); await get.text(); continue; }
      const src = get.headers.get("x-ep-read-source") ?? "unknown";
      const read = Number((await get.json()).version);
      window.push(now() - t0);
      bump(`${read >= wrote ? "fresh" : "stale"}_${src}`); // e.g. fresh_primary, stale_replica
    } catch (e) {
      bump("err_fetch");
    }
  }
  const g = (k) => counts[k] ?? 0;
  const all = Object.entries(counts).filter(([k]) => /^(fresh|stale)_/.test(k)).reduce((s, [, x]) => s + x, 0);
  const stale = Object.entries(counts).filter(([k]) => k.startsWith("stale_")).reduce((s, [, x]) => s + x, 0);
  const errs = Object.entries(counts).filter(([k]) => !/^(fresh|stale)_/.test(k)).reduce((s, [, x]) => s + x, 0);
  return {
    consistency: CONSISTENCY, pairs: all, fresh_primary: g("fresh_primary"), fresh_replica: g("fresh_replica"),
    stale_replica: g("stale_replica"), stale_primary: g("stale_primary"), other_source: all - g("fresh_primary") - g("fresh_replica") - g("stale_replica") - g("stale_primary"),
    stale_pct: r1(all ? (100 * stale) / all : 0), replica_share_pct: r1(all ? (100 * (g("fresh_replica") + g("stale_replica"))) / all : 0),
    errors: errs,
  };
}

// ---- writer through a failover -----------------------------------------------------------------------------------
async function writer() {
  const conns = await Promise.all(Array.from({ length: WRITERS }, (_, k) => connect("eventpulse", `s3-writer-${k}`)));
  const busy = new Array(WRITERS).fill(false);
  const acked = [];      // ids whose INSERT returned success
  const ackTimes = [];   // completion time (s since start) of every success
  const errTimes = [];
  const lat = [];
  const t0 = now(), end = t0 + DURATION_S * 1000, interval = 1000 / RATE;
  let next = t0, k = 0;
  const pending = [];
  while (next < end) {
    await sleep(Math.max(0, next - now()));
    next += interval;
    // the next free connection; if all are waiting (PgBouncer holds them during the switch) the slot is skipped
    let j = -1;
    for (let n = 0; n < WRITERS; n++) { const c = (k + n) % WRITERS; if (!busy[c]) { j = c; break; } }
    k++;
    if (j < 0) { bump("skipped"); continue; }
    busy[j] = true;
    const id = nextId(), start = now();
    pending.push((async () => {
      try {
        if (conns[j].dead) { conns[j] = await connect("eventpulse", `s3-writer-${j}`); bump("reconnect"); }
        await conns[j].query("INSERT INTO s3_probe (id) VALUES ($1)", [id]);
        const done = now();
        acked.push(id); ackTimes.push((done - t0) / 1000); lat.push(done - start); window.push(done - start);
        bump("ok");
      } catch (e) {
        errTimes.push((now() - t0) / 1000);
        bump(`err_${e.code ?? "conn"}`);
      } finally {
        busy[j] = false;
      }
    })());
  }
  await Promise.all(pending);
  await Promise.all(conns.map((c) => c.end().catch(() => {})));

  // longest stretch without any acknowledged write = the write outage seen by a client
  ackTimes.sort((a, b) => a - b);
  let gap = 0, gapAt = null;
  for (let i = 1; i < ackTimes.length; i++) if (ackTimes[i] - ackTimes[i - 1] > gap) { gap = ackTimes[i] - ackTimes[i - 1]; gapAt = ackTimes[i - 1]; }
  // lost = acknowledged by the old primary but not on the new one (asynchronous replication: the commit returned
  // before the standby had the WAL). Asked through PgBouncer, which now points at the new primary.
  let lost = null, lostSample = "";
  for (let attempt = 0; attempt < 10 && lost === null; attempt++) {
    try {
      const c = await connect("eventpulse", "s3-writer-check");
      const r = await c.query("SELECT id FROM unnest($1::bigint[]) AS a(id) WHERE NOT EXISTS (SELECT 1 FROM s3_probe p WHERE p.id = a.id)", [acked]);
      lost = r.rowCount; lostSample = r.rows.slice(0, 5).map((x) => x.id).join(" ");
      await c.end();
    } catch { await sleep(1000); }
  }
  const l = lat.sort((a, b) => a - b);
  const errs = Object.entries(counts).filter(([key]) => key.startsWith("err_")).reduce((s, [, x]) => s + x, 0);
  return {
    rate: RATE, planned: Math.round(RATE * DURATION_S), acked: acked.length, errors: errs, skipped: counts.skipped ?? 0,
    reconnects: counts.reconnect ?? 0, first_err_s: r1(errTimes.length ? Math.min(...errTimes) : null),
    last_err_s: r1(errTimes.length ? Math.max(...errTimes) : null),
    outage_s: r1(gap), outage_starts_s: r1(gapAt), latency_p50_ms: r1(pct(l, 0.5)), latency_p99_ms: r1(pct(l, 0.99)),
    latency_max_ms: r1(l.at(-1) ?? null), lost_acked: lost ?? "", lost_sample: lostSample,
  };
}

const started = new Date().toISOString();
let result;
try {
  result = await { "ryw-raw": rywRaw, "ryw-api": rywApi, writer }[MODE]();
} finally {
  clearInterval(ticker);
  if (TEXTFILE) rmSync(TEXTFILE, { force: true });
}
const row = { testid: TESTID, phase: PART, variant: VARIANT, ...result };
writeFileSync(args.out ?? "/dev/stdout", JSON.stringify(row) + "\n");
console.error(`[s3 driver] ${TESTID} started ${started}: ${JSON.stringify(result)}`);
process.exit(0);
