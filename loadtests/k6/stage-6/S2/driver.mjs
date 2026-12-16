// S2 Transaction pooling pitfalls: the driver. One process, many Postgres client connections (node-postgres `pg`,
// the library every EventPulse service uses), so I control exactly which client does what and when.
// run.sh calls it once per run:
//
//   node driver.mjs --case <prepared|set|advisory|idle_tx> --variant <name> --mode <transaction|session|direct>
//                   --testid <id> --out <result.json> [--duration 20] [options below]
//
// Connection targets (env, set by run.sh): PGB_HOST / PGB_PORT (pgbouncer-s1), PG_HOST / PG_PORT (pg-s1 directly),
// PGUSER / PGPASSWORD. mode -> where the clients connect:
//   transaction  PgBouncer, database s1          (pool_mode=transaction: a server connection per TRANSACTION)
//   session      PgBouncer, database s1_session  (pool_mode=session: a server connection per CLIENT CONNECTION)
//   direct       Postgres itself, database s1    (the control: one backend per client, no pooler)
// An extra "observer" connection always goes DIRECT to Postgres (pg_locks, pg_stat_activity), so watching never uses
// the pool that is being tested.
//
// Every case counts outcomes per operation and writes ONE flat JSON object (one summary row, via analyze.py jsonrow).
// While it runs it also writes ep_s2_* gauges/counters to a node_exporter textfile (--textfile) once a second.
import { createRequire } from "node:module";
import { writeFileSync, renameSync, rmSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

// `pg` is a dependency of packages/pg (the repo's pool factory); resolve it from there instead of adding a
// package.json to the experiment folder.
const HERE = dirname(fileURLToPath(import.meta.url));
const require = createRequire(resolve(HERE, "../../../../packages/pg/package.json"));
const { Client } = require("pg");

// ---- arguments ---------------------------------------------------------------------------------------------------
const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const num = (k, d) => (args[k] === undefined ? d : Number(args[k]));
const CASE = args.case;
const VARIANT = args.variant ?? "";
const MODE = args.mode ?? "transaction";
const TESTID = args.testid ?? `s2-${CASE}-${VARIANT}`;
const DURATION_S = num("duration", 20);
const CLIENTS = num("clients", 8); //            prepared, set: client connections (more than the pool size)
const WORKERS = num("workers", 6); //            advisory: workers competing for one leader lock
const HOLD_MS = num("hold-ms", 50); //           advisory: how long a leader "works" while holding the lock
const LOCK_KIND = args["lock-kind"] ?? "session"; // advisory: session (pg_try_advisory_lock) | xact (..._xact_lock)
const NORMAL_CLIENTS = num("normal-clients", 20); // idle_tx: well-behaved clients
const NORMAL_RATE = num("normal-rate", 20); //   idle_tx: queries per second per well-behaved client (open loop)
const STUCK = num("stuck", 0); //                idle_tx: clients that BEGIN and then go idle inside the transaction
const STUCK_AT_S = num("stuck-at", 10); //       idle_tx: when the stuck clients start
const STUCK_HOLD_S = num("stuck-hold", 40); //   idle_tx: how long they stay idle in the transaction
const TEXTFILE = args.textfile ?? "";
if (!["prepared", "set", "advisory", "idle_tx"].includes(CASE)) throw new Error(`unknown --case ${CASE}`);
if (!["transaction", "session", "direct"].includes(MODE)) throw new Error(`unknown --mode ${MODE}`);

const target = () =>
  MODE === "direct"
    ? { host: process.env.PG_HOST, port: Number(process.env.PG_PORT ?? 5432), database: "s1" }
    : { host: process.env.PGB_HOST, port: Number(process.env.PGB_PORT ?? 6432), database: MODE === "session" ? "s1_session" : "s1" };
const observerTarget = { host: process.env.PG_HOST, port: Number(process.env.PG_PORT ?? 5432), database: "s1" };

// A client that never crashes the process: PgBouncer may close a connection under us (idle_transaction_timeout,
// query_wait_timeout); node-postgres then emits 'error' on the client, which would kill the process if unhandled.
async function connect(t = target(), name = "s2") {
  const c = new Client({ ...t, application_name: name });
  c.dead = false;
  c.on("error", () => { c.dead = true; });
  c.on("end", () => { c.dead = true; });
  await c.connect();
  return c;
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const now = () => performance.now();

// ---- outcome counters + live textfile ----------------------------------------------------------------------------
const counts = {}; // outcome -> count
const bump = (k, n = 1) => { counts[k] = (counts[k] ?? 0) + n; };
const gauges = {}; // name -> value (written as ep_s2_<name>)
const errName = (e) => (e && e.code ? `err_${e.code}` : `err_${(e?.message ?? "unknown").replace(/[^a-z]+/gi, "_").slice(0, 30)}`);
const L = (extra = "") => `case="${CASE}",variant="${VARIANT}",mode="${MODE}",testid="${TESTID}"${extra}`;
function writeTextfile() {
  if (!TEXTFILE) return;
  const lines = ["# TYPE ep_s2_ops_total counter"];
  for (const [k, v] of Object.entries(counts)) lines.push(`ep_s2_ops_total{${L(`,outcome="${k}"`)}} ${v}`);
  for (const [k, v] of Object.entries(gauges)) {
    lines.push(`# TYPE ep_s2_${k} gauge`, `ep_s2_${k}{${L()}} ${Number.isFinite(v) ? v : 0}`);
  }
  writeFileSync(`${TEXTFILE}.tmp`, lines.join("\n") + "\n");
  renameSync(`${TEXTFILE}.tmp`, TEXTFILE); // write then rename: node_exporter never reads half a file
}
const ticker = setInterval(writeTextfile, 1000);

function pct(sorted, q) {
  if (!sorted.length) return null;
  return sorted[Math.max(0, Math.min(sorted.length - 1, Math.ceil(q * sorted.length) - 1))];
}
const r2 = (v) => (v === null || v === undefined ? "" : Math.round(v * 100) / 100);

// ---- case 1: named prepared statements ----------------------------------------------------------------------------
// Every client prepares a statement with the SAME name, "ep_probe", but half the clients give it a different text:
//   even clients: SELECT $1::int + 1        odd clients: SELECT $1::int * 2
// node-postgres sends Parse once per connection and then only Bind/Execute for "ep_probe". With PgBouncer in
// transaction mode the next Bind may go to another server connection, where "ep_probe" is missing (error 26000),
// already exists from another client (42P05), or - the worst case - exists with the OTHER client's text: the query
// runs and returns a wrong answer without any error. PgBouncer >= 1.21 with max_prepared_statements > 0 tracks the
// statements per client and renames them on the server, which should make all of this disappear.
async function casePrepared() {
  const clients = await Promise.all(Array.from({ length: CLIENTS }, (_, i) => connect(target(), `s2-prep-${i}`)));
  const end = now() + DURATION_S * 1000;
  await Promise.all(
    clients.map(async (c, k) => {
      const text = k % 2 === 0 ? "SELECT $1::int + 1 AS v" : "SELECT $1::int * 2 AS v";
      const expect = (i) => (k % 2 === 0 ? i + 1 : i * 2);
      let i = 1;
      while (now() < end) {
        let cl = c;
        try {
          if (cl.dead) { c = cl = await connect(target(), `s2-prep-${k}`); bump("reconnect"); }
          const res = await cl.query({ name: "ep_probe", text, values: [i] });
          bump(Number(res.rows[0].v) === expect(i) ? "ok" : "wrong_result");
        } catch (e) {
          bump(errName(e));
        }
        i++;
      }
    }),
  );
  await Promise.all(clients.map((c) => c.end().catch(() => {})));
  const ops = Object.entries(counts).filter(([k]) => k !== "reconnect").reduce((s, [, v]) => s + v, 0);
  const bad = ops - (counts.ok ?? 0);
  return {
    ops, ok: counts.ok ?? 0, wrong_result: counts.wrong_result ?? 0,
    err_missing: counts.err_26000 ?? 0, err_duplicate: counts.err_42P05 ?? 0,
    err_other: bad - (counts.wrong_result ?? 0) - (counts.err_26000 ?? 0) - (counts.err_42P05 ?? 0),
    reconnects: counts.reconnect ?? 0,
    broken_pct: r2(ops ? (100 * bad) / ops : 0),
    verdict: bad === 0 ? "CORRECT" : (counts.wrong_result ?? 0) > 0 ? "BROKEN:wrong_results" : "BROKEN:errors",
  };
}

// ---- case 2: session SET -----------------------------------------------------------------------------------------
// Clients 0..CLIENTS/2-1 are "setters": once, at the start, they run SET ep.owner = 'c<k>' (a custom setting, it
// stands for "SET search_path / role / tenant" in real code). Client 0 also runs SET statement_timeout = '25ms'.
// The rest are "readers" and never SET anything. Then every client loops on
//   SELECT current_setting('ep.owner', true) AS owner, pg_sleep(0.03)
// and I classify what it saw: a setter must see its own value (else "lost"), a reader must see nothing (else
// "foreign"). The 30 ms sleep is longer than the 25 ms timeout, so any client whose query lands on the server
// connection that got client 0's statement_timeout is cancelled (57014) by a setting it never made.
async function caseSet() {
  const clients = await Promise.all(Array.from({ length: CLIENTS }, (_, i) => connect(target(), `s2-set-${i}`)));
  const setters = Math.floor(CLIENTS / 2);
  for (let k = 0; k < setters; k++) await clients[k].query(`SET ep.owner = 'c${k}'`);
  await clients[0].query("SET statement_timeout = '25ms'");
  const end = now() + DURATION_S * 1000;
  await Promise.all(
    clients.map(async (c, k) => {
      const role = k < setters ? "setter" : "reader";
      while (now() < end) {
        try {
          const res = await c.query("SELECT current_setting('ep.owner', true) AS owner, pg_sleep(0.03)");
          const owner = res.rows[0].owner || "";
          if (role === "setter") bump(owner === `c${k}` ? "setter_ok" : owner === "" ? "setter_lost" : "setter_foreign");
          else bump(owner === "" ? "reader_ok" : "reader_foreign");
        } catch (e) {
          // client 0 set the timeout itself: its own cancellations are expected, everyone else's are a leak
          bump(e.code === "57014" ? (k === 0 ? "cancel_self" : "cancel_leaked") : errName(e));
          if (c.dead) { c = await connect(target(), `s2-set-${k}`); bump("reconnect"); }
        }
      }
    }),
  );
  await Promise.all(clients.map((c) => c.end().catch(() => {})));
  const g = (k) => counts[k] ?? 0;
  const ops = Object.entries(counts).filter(([k]) => k !== "reconnect").reduce((s, [, v]) => s + v, 0);
  const leaked = g("reader_foreign") + g("setter_foreign") + g("cancel_leaked");
  const lost = g("setter_lost");
  return {
    ops, setter_ok: g("setter_ok"), setter_lost: lost, setter_foreign: g("setter_foreign"),
    reader_ok: g("reader_ok"), reader_foreign: g("reader_foreign"), cancel_self: g("cancel_self"),
    cancel_leaked: g("cancel_leaked"),
    err_other: ops - g("setter_ok") - lost - g("setter_foreign") - g("reader_ok") - g("reader_foreign") - g("cancel_self") - g("cancel_leaked"),
    leaked_pct: r2(ops ? (100 * leaked) / ops : 0),
    lost_pct: r2(g("setter_ok") + lost + g("setter_foreign") ? (100 * lost) / (g("setter_ok") + lost + g("setter_foreign")) : 0),
    verdict: leaked === 0 && lost === 0 ? "CORRECT" : leaked > 0 ? "BROKEN:leaked_state" : "BROKEN:lost_state",
  };
}

// ---- case 3: advisory locks (leader election) ---------------------------------------------------------------------
// WORKERS workers try to become THE leader with one advisory lock key, like outbox-relay's leader lock.
// session kind: SELECT pg_try_advisory_lock(k) ... work HOLD_MS ... SELECT pg_advisory_unlock(k)
//   A session lock belongs to the SERVER connection. In transaction mode the worker's next statement may run on
//   another server connection: the unlock returns false (it is not the owner there) and the lock stays on the
//   first connection, where the NEXT client that lands on it gets "true" again (the lock is re-entrant for the
//   same session) - two leaders at once.
// xact kind: BEGIN; SELECT pg_try_advisory_xact_lock(k); ... SELECT pg_sleep(HOLD_MS) ...; COMMIT
//   The lock lives exactly as long as the transaction, which is also how long PgBouncer keeps the server
//   connection for this client: safe in transaction mode, but it holds a server connection while it works.
// I count, in this process, how many workers believe they are leader at the same moment (max_leaders must be 1),
// and after every worker has DISCONNECTED I ask Postgres (directly) how many advisory locks are still held.
async function caseAdvisory() {
  const KEY = 4242;
  const observer = await connect(observerTarget, "s2-observer");
  await observer.query("SELECT pg_advisory_unlock_all()"); // nothing left from an earlier run on this connection
  const workers = await Promise.all(Array.from({ length: WORKERS }, (_, i) => connect(target(), `s2-adv-${i}`)));
  let leaders = 0, maxLeaders = 0;
  const lockCount = async () =>
    Number((await observer.query("SELECT count(*)::int AS n FROM pg_locks WHERE locktype = 'advisory' AND granted")).rows[0].n);
  const sampler = setInterval(async () => { try { gauges.advisory_locks = await lockCount(); } catch {} gauges.leaders = leaders; }, 1000);
  const end = now() + DURATION_S * 1000;
  await Promise.all(
    workers.map(async (c, k) => {
      while (now() < end) {
        try {
          if (LOCK_KIND === "xact") {
            await c.query("BEGIN");
            const got = (await c.query("SELECT pg_try_advisory_xact_lock($1) AS got", [KEY])).rows[0].got;
            if (got) {
              bump("acquired"); if (leaders > 0) bump("overlap"); leaders++; maxLeaders = Math.max(maxLeaders, leaders);
              await c.query("SELECT pg_sleep($1)", [HOLD_MS / 1000]);
              leaders--; // before COMMIT: the lock is still held, nobody else can have got it yet
            } else bump("not_acquired");
            await c.query("COMMIT");
            if (!got) await sleep(10);
          } else {
            const got = (await c.query("SELECT pg_try_advisory_lock($1) AS got", [KEY])).rows[0].got;
            if (got) {
              bump("acquired"); if (leaders > 0) bump("overlap"); leaders++; maxLeaders = Math.max(maxLeaders, leaders);
              await sleep(HOLD_MS); // "work"; in transaction mode no server connection is held now
              leaders--; // before the unlock, for the same reason as above
              const ok = (await c.query("SELECT pg_advisory_unlock($1) AS ok", [KEY])).rows[0].ok;
              bump(ok ? "unlock_ok" : "unlock_false");
            } else {
              bump("not_acquired");
              await sleep(10);
            }
          }
        } catch (e) {
          bump(errName(e));
          await c.query("ROLLBACK").catch(() => {});
        }
      }
    }),
  );
  const locksBeforeDisconnect = await lockCount();
  await Promise.all(workers.map((c) => c.end().catch(() => {})));
  await sleep(1000); // PgBouncer runs DISCARD ALL (session pools) when a client leaves; give it a moment
  const locksAfterDisconnect = await lockCount();
  clearInterval(sampler);
  await observer.end().catch(() => {});
  const g = (k) => counts[k] ?? 0;
  const errs = Object.entries(counts).filter(([k]) => k.startsWith("err_")).reduce((s, [, v]) => s + v, 0);
  return {
    acquired: g("acquired"), not_acquired: g("not_acquired"), overlaps: g("overlap"), max_leaders: maxLeaders,
    unlock_ok: g("unlock_ok"), unlock_false: g("unlock_false"), errors: errs,
    locks_before_disconnect: locksBeforeDisconnect, locks_after_disconnect: locksAfterDisconnect,
    verdict: maxLeaders <= 1 && locksAfterDisconnect === 0 && g("unlock_false") === 0
      ? "CORRECT"
      : maxLeaders > 1 ? "BROKEN:two_leaders" : locksAfterDisconnect > 0 ? "BROKEN:leaked_lock" : "BROKEN:unlock_false",
  };
}

// ---- case 4: idle in transaction (pool starvation) ---------------------------------------------------------------
// NORMAL_CLIENTS well-behaved clients each send SELECT 1 at NORMAL_RATE per second, on a fixed schedule (open loop:
// latency is measured from when the query SHOULD have started, so queueing time is included, not hidden).
// At STUCK_AT_S, STUCK clients run BEGIN; SELECT 1; and then do nothing for STUCK_HOLD_S seconds before COMMIT,
// like a request handler that opened a transaction and then waits on an HTTP call. In transaction mode each of them
// pins one server connection for the whole time. If STUCK >= pool size, nobody else can run: the normal clients
// queue in PgBouncer until query_wait_timeout fails them. idle_transaction_timeout (when > 0) is PgBouncer's guard:
// it disconnects a client that sits idle inside a transaction longer than that.
async function caseIdleTx() {
  const observer = await connect(observerTarget, "s2-observer");
  const normals = await Promise.all(Array.from({ length: NORMAL_CLIENTS }, (_, i) => connect(target(), `s2-normal-${i}`)));
  const lat = []; // [start offset s, latency ms] of successful normal queries
  let window = []; // latencies of the last second, for the live p99 gauge
  const t0 = now();
  const end = t0 + DURATION_S * 1000;
  const stuckStart = t0 + STUCK_AT_S * 1000, stuckEnd = stuckStart + STUCK_HOLD_S * 1000;
  const sampler = setInterval(async () => {
    const w = window.sort((a, b) => a - b); window = [];
    gauges.normal_p99_ms = pct(w, 0.99) ?? 0;
    gauges.normal_ok_per_s = w.length;
    try {
      gauges.idle_in_tx = Number((await observer.query(
        "SELECT count(*)::int AS n FROM pg_stat_activity WHERE state LIKE 'idle in transaction%' AND datname = 's1'")).rows[0].n);
    } catch {}
  }, 1000);

  const stuckJob = (async () => {
    if (!STUCK) return;
    await sleep(Math.max(0, stuckStart - now()));
    await Promise.all(Array.from({ length: STUCK }, async (_, i) => {
      let c;
      try {
        c = await connect(target(), `s2-stuck-${i}`);
        await c.query("BEGIN");
        await c.query("SELECT 1");
        bump("stuck_began");
        await sleep(STUCK_HOLD_S * 1000);
        await c.query("COMMIT");
        bump("stuck_committed");
      } catch (e) {
        bump(c && c.dead ? "stuck_killed" : `stuck_${errName(e)}`);
      } finally {
        c?.end().catch(() => {});
      }
    }));
  })();

  const interval = 1000 / NORMAL_RATE;
  await Promise.all(normals.map(async (c, k) => {
    let next = t0 + (k * interval) / NORMAL_CLIENTS; // spread the clients over one interval
    while (next < end) {
      await sleep(Math.max(0, next - now()));
      const planned = next;
      next += interval;
      try {
        if (c.dead) { c = await connect(target(), `s2-normal-${k}`); bump("reconnect"); }
        await c.query("SELECT 1");
        const ms = now() - planned;
        lat.push([(planned - t0) / 1000, ms]); window.push(ms);
        bump("ok");
      } catch (e) {
        bump(errName(e));
      }
      // a slow answer makes the client late; skip the slots that are already in the past instead of firing a burst
      if (now() > next + interval) { bump("skipped", Math.floor((now() - next) / interval)); next = now(); }
    }
  }));
  await stuckJob;
  clearInterval(sampler);
  await Promise.all(normals.map((c) => c.end().catch(() => {})));
  await observer.end().catch(() => {});

  const all = lat.map(([, ms]) => ms).sort((a, b) => a - b);
  const during = lat.filter(([s]) => s >= STUCK_AT_S && s < STUCK_AT_S + STUCK_HOLD_S).map(([, ms]) => ms).sort((a, b) => a - b);
  const g = (k) => counts[k] ?? 0;
  const errs = Object.entries(counts).filter(([k]) => k.startsWith("err_")).reduce((s, [, v]) => s + v, 0);
  const planned = Math.round(NORMAL_CLIENTS * NORMAL_RATE * DURATION_S);
  return {
    planned, ok: g("ok"), errors: errs, skipped: g("skipped"), reconnects: g("reconnect"),
    ok_pct: r2((100 * g("ok")) / planned),
    p50_ms: r2(pct(all, 0.5)), p99_ms: r2(pct(all, 0.99)), max_ms: r2(all.at(-1) ?? null),
    stuck_p99_ms: r2(pct(during, 0.99)), stuck_max_ms: r2(during.at(-1) ?? null),
    stuck_began: g("stuck_began"), stuck_committed: g("stuck_committed"), stuck_killed: g("stuck_killed"),
    verdict: errs === 0 && g("skipped") === 0 && (pct(during, 0.99) ?? 0) < 1000 ? "OK" : errs > 0 ? "STARVED:errors" : "STARVED:slow",
  };
}

// ---- main --------------------------------------------------------------------------------------------------------
const started = new Date().toISOString();
let result;
try {
  result = await { prepared: casePrepared, set: caseSet, advisory: caseAdvisory, idle_tx: caseIdleTx }[CASE]();
} finally {
  clearInterval(ticker);
  if (TEXTFILE) rmSync(TEXTFILE, { force: true }); // gap in Grafana between runs, not a frozen last value
}
const row = { testid: TESTID, phase: CASE, variant: VARIANT, mode: MODE, ...result };
writeFileSync(args.out ?? "/dev/stdout", JSON.stringify(row) + "\n");
console.error(`[s2 driver] ${TESTID} started ${started}: ${JSON.stringify(result)}`);
process.exit(0);
