// C7: Concurrent identical requests
// ONE k6 script for the three phases of C7 (PHASE env):
//
//   measured   bursts. Every iteration is one GROUP: CONC (50) byte-for-byte identical requests with the same key
//              (the body's event_id, no Idempotency-Key header), sent at the same moment with http.batch. Then the
//              ones that got 409 wait Retry-After and are sent once more (RETRY=1). With IDEM on, the API's SET NX
//              should let exactly one of the 50 produce; the others get 409 (key still inflight) or 202 with
//              Idempotent-Replayed: true (key already done). With IDEM off every one of them is produced.
//   crash      the API was started armed with FAULTS=api:after-produce-before-complete@1, so the first request
//              that produced its event SIGKILLs the process before it marks its key done. CRASH_KEYS VUs each send
//              one burst of CONC for their own key at the same moment (synchronised in setup()). What do the
//              losers get: 409 (answered before the kill) or a broken connection (status 0)?
//   recover    the API was restarted (unarmed). Each VU retries its crash key every POLL_MS until it gets a 202
//              (or RECOVER_MAX_S passes): the keys left inflight by the crash give 409 until IDEM_INFLIGHT_TTL_S
//              frees them. Records the time from the kill (KILL_MS) to that 202, then sends once more (expected:
//              a replay).
//
// event_id: <RUN_ID>-<block>-4000-8000-<i, 12 hex>, block 0001 = burst group i, 0002 = crash key i. run.sh counts
// Kafka records and Postgres rows per event_id with these.
//
// Env:
//   PHASE        measured | crash | recover
//   RATE         groups per second (measured; open model, constant-arrival-rate)
//   DURATION     e.g. 60s (measured)
//   CONC         requests per burst (default 50)
//   RETRY        1 = the 409s of a burst are sent once more after Retry-After (measured only; default 1)
//   CRASH_KEYS   keys (= VUs) in the crash and recover phases (default 20)
//   KILL_MS      epoch ms of the API's death (recover)
//   POLL_MS      retry interval while recovering (default 250)
//   RECOVER_MAX_S  give up on a key after this many seconds of polling (default 90)
//   IDEM, TTL    tags only: run.sh starts the API with IDEM_ENABLED and IDEM_INFLIGHT_TTL_S
//   RUN_ID       8 hex chars, unique per pass or trial
//   BASE_MS      epoch ms; key i has occurred_at = BASE_MS + i ms (the crash and recover phases use the same value,
//                so the recover body is byte-for-byte the crash body: a replay, never a 422)
//   API_KEY      bearer key of the one tenant
//
// Response-class counters (resp_202 / resp_409 / resp_other) are read by loadtests/k6/analyze.py
// (--ok-code 202 --fail-code 409). A 409 is a RIGHT answer here (the key is inflight), so the analyzer's error verdict
// is not a failure; the outcome counters below are what C7 is about.
import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

const PHASE = __ENV.PHASE || "measured";
const CONC = Number(__ENV.CONC || 50);
const RETRY = (__ENV.RETRY || "1") === "1";
const CRASH_KEYS = Number(__ENV.CRASH_KEYS || 20);
const KILL_MS = Number(__ENV.KILL_MS || 0);
const POLL_MS = Number(__ENV.POLL_MS || 250);
const RECOVER_MAX_S = Number(__ENV.RECOVER_MAX_S || 90);
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const BASE_MS = Number(__ENV.BASE_MS || 0);
const API_KEY = __ENV.API_KEY || "";
const URL = `${__ENV.BASE_URL || "http://localhost:8000"}/v1/events`;
if (!["measured", "crash", "recover"].includes(PHASE)) throw new Error(`PHASE must be measured | crash | recover, not ${PHASE}`);
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!(BASE_MS > 0)) throw new Error("BASE_MS must be an epoch in ms");
if (!API_KEY) throw new Error("API_KEY is required");
if (!(CONC >= 2 && CONC <= 200)) throw new Error("CONC must be 2..200");
if (PHASE === "recover" && !(KILL_MS > 0)) throw new Error("KILL_MS (epoch ms of the kill) is required in the recover phase");

// What one request can get (the "outcome" tag of c7_requests):
//   new          202 without Idempotent-Replayed: this request produced the event
//   replayed     202 with Idempotent-Replayed: true: answered from Redis, nothing produced
//   in_progress  409: the key was inflight (another request is producing it, or one died holding it)
//   conn_error   status 0: no HTTP answer (connection reset or refused: the API died or is not up yet)
//   other        anything else (5xx, 4xx, a timeout)
const OUTCOMES = ["new", "replayed", "in_progress", "conn_error", "other"];
// attempt: first = the burst, retry = a 409 sent again after Retry-After, crash = the burst while the API dies,
// recover = a poll after the restart, after = one more request once a key has recovered (should be a replay).
const ATTEMPTS = { measured: ["first", "retry"], crash: ["crash"], recover: ["recover", "after"] }[PHASE];

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_409");
const respOther = new Counter("resp_other");      // 422, 5xx, and status 0 (connection error or timeout)
const requests = new Counter("c7_requests");      // one per request, tagged attempt and outcome
const groups = new Counter("c7_groups");          // measured: one per burst, tagged new = 0 | 1 | many (requests that produced)
const keys = new Counter("c7_keys");              // recover: one per crash key, tagged result
const recoverMs = new Trend("c7_recover_ms");     // recover: kill -> the key's first 202, tagged waited = yes | no

// One threshold per sub-metric that can never fail. Its only job: k6's summary export then contains
// "c7_requests{attempt:X,outcome:Y}" etc., which run.sh reads from the lap JSON.
const thresholds = {};
for (const a of ATTEMPTS) for (const o of OUTCOMES) thresholds[`c7_requests{attempt:${a},outcome:${o}}`] = ["count>=0"];
if (PHASE === "measured") for (const n of ["0", "1", "many"]) thresholds[`c7_groups{new:${n}}`] = ["count>=0"];
if (PHASE === "recover") {
  for (const r of ["new", "replayed", "gave_up"]) thresholds[`c7_keys{result:${r}}`] = ["count>=0"];
  for (const w of ["yes", "no"]) thresholds[`c7_recover_ms{waited:${w}}`] = ["max>=0"];
}

const scenarios = {
  measured: {
    bursts: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 6),
      timeUnit: "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 30),
      maxVUs: Number(__ENV.MAX_VUS || 200),   // dropped_iterations > 0 = some bursts were never sent: invalid pass
    },
  },
  // One iteration per VU; every VU is one key. maxDuration only bounds a hung request.
  crash: { burst: { executor: "per-vu-iterations", vus: CRASH_KEYS, iterations: 1, maxDuration: "60s" } },
  recover: { poll: { executor: "per-vu-iterations", vus: CRASH_KEYS, iterations: 1, maxDuration: `${RECOVER_MAX_S + 30}s` } },
}[PHASE];

export const options = {
  discardResponseBodies: true,   // only status codes and headers are needed
  // http.batch sends at most batchPerHost requests to one host at a time (default 6): raise it so the whole burst
  // leaves at once, each on its own connection.
  batch: CONC,
  batchPerHost: CONC,
  tags: { idem: __ENV.IDEM || "none", ttl: __ENV.TTL || "none", phase: PHASE },
  thresholds,
  scenarios,
};

const hex12 = (i) => i.toString(16).padStart(12, "0");
const blockOf = PHASE === "measured" ? "0001" : "0002";
const isoAt = (ms) => new Date(ms).toISOString();
function body(i) {
  return JSON.stringify({
    event_id: `${RUN_ID}-${blockOf}-4000-8000-${hex12(i)}`,
    type: "c7.concurrent",
    occurred_at: isoAt(BASE_MS + i),
    schema_version: 1,
    payload: { n: i, qty: 10 },
  });
}
const HEADERS = { "content-type": "application/json", authorization: `Bearer ${API_KEY}` };

function outcomeOf(r) {
  if (r.status === 202) return r.headers["Idempotent-Replayed"] === "true" ? "replayed" : "new";
  if (r.status === 409) return "in_progress";
  if (r.status === 0) return "conn_error";
  return "other";
}
function count(r, attempt) {
  const outcome = outcomeOf(r);
  const tags = { attempt, outcome };
  if (r.status === 202) respOk.add(1, tags);
  else if (r.status === 409) respFail.add(1, tags);
  else respOther.add(1, tags);
  requests.add(1, tags);
  return outcome;
}
function burst(text, n, attempt) {
  const req = ["POST", URL, text, { headers: HEADERS, tags: { attempt }, timeout: "10s" }];
  return http.batch(Array.from({ length: n }, () => req));
}

// crash: all VUs wait for the same moment, so the CRASH_KEYS bursts really overlap.
export function setup() {
  return { startMs: Date.now() + 1500 };
}

function measured() {
  const i = exec.scenario.iterationInTest;
  const text = body(i);
  const res = burst(text, CONC, "first");
  const first = res.map((r) => count(r, "first"));
  let produced = first.filter((o) => o === "new").length;
  const waiting = first.filter((o) => o === "in_progress").length;
  if (RETRY && waiting > 0) {
    // The API says when to come back (Retry-After, seconds; 1 by default). Capped at 5 s so a bad header cannot
    // stall a VU.
    const ra = Number(res.find((r) => r.status === 409).headers["Retry-After"]);
    sleep(ra >= 0 && ra <= 5 ? ra : 1);
    produced += burst(text, waiting, "retry").map((r) => count(r, "retry")).filter((o) => o === "new").length;
  }
  groups.add(1, { new: produced === 0 ? "0" : produced === 1 ? "1" : "many" });
}

function crash(data) {
  const i = exec.vu.idInTest - 1;
  const wait = data.startMs - Date.now();
  if (wait > 0) sleep(wait / 1000);
  burst(body(i), CONC, "crash").forEach((r) => count(r, "crash"));
}

function recover() {
  const i = exec.vu.idInTest - 1;
  const text = body(i);
  const deadline = Date.now() + RECOVER_MAX_S * 1000;
  let waited = false;
  while (Date.now() < deadline) {
    const r = http.post(URL, text, { headers: HEADERS, tags: { attempt: "recover" }, timeout: "10s" });
    const o = count(r, "recover");
    if (o === "new" || o === "replayed") {
      recoverMs.add(Date.now() - KILL_MS, { waited: waited ? "yes" : "no" });
      keys.add(1, { result: o });
      // Once more: the key is done now, so this must be a replay (and nothing is produced).
      count(http.post(URL, text, { headers: HEADERS, tags: { attempt: "after" }, timeout: "10s" }), "after");
      return;
    }
    if (o === "in_progress") waited = true;
    sleep(POLL_MS / 1000);
  }
  keys.add(1, { result: "gave_up" });
}

export default function (data) {
  if (PHASE === "measured") return measured();
  if (PHASE === "crash") return crash(data);
  return recover();
}
