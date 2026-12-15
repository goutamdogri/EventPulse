// C3: Crash at every step
// ONE k6 script for every cell. A cell = one crash point. The load is THE SAME in every cell; only the process that
// run.sh kills (and where in its code it dies) changes. So any difference between cells comes from the crash point.
//
// Two scenarios run side by side for the whole cell:
//   events  RATE events/s through the ingest-api (POST /v1/events). Event i (i = 0 .. N_EVENTS-1) is sent once by
//           the arrival slot i, by a client that behaves like a real one: on a network error, a 409 (the key is still
//           "in progress") or a 503 it retries THE SAME event (same event_id = same idempotency key) until it gets a
//           202 or RETRY_MAX_S passes. This is what at-least-once delivery from the client side looks like.
//   config  CONFIG_RATE tenant config changes/s through the admin-api (PUT /v1/admin/tenants/<t>/config). Every PUT
//           commits a new version AND an outbox row in one transaction; the outbox-relay publishes the rows to Kafka.
//           This keeps the relay busy, so a relay crash happens in the middle of real work.
//
//   N_EVENTS     events of the cell (run.sh: RATE x SEND_S). The arrival slots after N_EVENTS send nothing
//   RUN_ID       8 hex chars, the first block of every event_id. One cell = one RUN_ID, so cells never share keys
//   POINT        the crash point of the cell (tag only, so Grafana can split the cells)
//   RETRY_MAX_S  how long one event is retried before the client gives up (must be longer than IDEM_INFLIGHT_TTL_S,
//                30 s: a key stranded "in progress" by a crash answers 409 until that TTL frees it)
//   GRACE        gracefulStop of the events scenario: iterations still retrying when DURATION ends may finish
//   CONFIG_RATE  config PUTs/s (0 = no config scenario); CONFIG_TENANTS the tenant ids, comma-separated
//   RATE, DURATION, API_KEY, ADMIN_KEY, BASE_URL, ADMIN_URL, PHASE, PRE_VUS, MAX_VUS
//
// Response-class counters (resp_202 / resp_503 / resp_other) are read by loadtests/k6/analyze.py (--ok-code 202).
// Here they count the FINAL outcome of each event (after its retries), not single attempts: resp_202 = the event was
// accepted in the end, resp_503 / resp_other = the client gave up (must be 0). The attempts are in c3_attempts.
import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

const N = Number(__ENV.N_EVENTS || 30000);
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const API_KEY = __ENV.API_KEY || "";
const ADMIN_KEY = __ENV.ADMIN_KEY || "";
const RETRY_MAX_MS = Number(__ENV.RETRY_MAX_S || 120) * 1000;
const CONFIG_RATE = Number(__ENV.CONFIG_RATE || 0);
const CONFIG_TENANTS = (__ENV.CONFIG_TENANTS || "").split(",").filter(Boolean);
const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
const ADMIN_URL = __ENV.ADMIN_URL || "http://localhost:8020";
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!API_KEY) throw new Error("API_KEY is required");
if (CONFIG_RATE > 0 && (!ADMIN_KEY || CONFIG_TENANTS.length === 0)) throw new Error("CONFIG_RATE > 0 needs ADMIN_KEY and CONFIG_TENANTS");

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");
// Every attempt that did NOT end the event, by kind: network (connection refused/reset: the API is dead or
// restarting), 409 (key in progress), 503 (Kafka or Redis not ready), other.
const attempts = new Counter("c3_attempts");
// 202 with Idempotent-Replayed: true. The API had already accepted this event before it died, the client never got
// the answer, and the retry got the stored result. The event was produced once.
const replayed = new Counter("c3_replayed");
// Events that needed more than one attempt, and how long they took from the first attempt to their 202. This is the
// recovery time as the CLIENT sees it.
const retried = new Counter("c3_retried");
const recoverMs = new Trend("c3_recover_ms");
const gaveUp = new Counter("c3_gave_up");
const sent = new Counter("c3_sent");          // events started (one per arrival slot < N_EVENTS)
const configPut = new Counter("c3_config_put");   // config PUTs by status (200 expected)

const scenarios = {
  events: {
    executor: "constant-arrival-rate",
    exec: "events",
    rate: Number(__ENV.RATE || 500),
    timeUnit: "1s",
    duration: __ENV.DURATION || "75s",
    // While the API restarts (about 1-3 s) every new event waits and retries, so up to RATE x downtime iterations
    // are in flight at once. maxVUs must cover that, or k6 drops arrivals (dropped_iterations > 0 = the cell is invalid).
    preAllocatedVUs: Number(__ENV.PRE_VUS || 200),
    maxVUs: Number(__ENV.MAX_VUS || 2500),
    gracefulStop: __ENV.GRACE || "150s",
  },
};
if (CONFIG_RATE > 0) {
  scenarios.config = {
    executor: "constant-arrival-rate",
    exec: "config",
    rate: CONFIG_RATE,
    timeUnit: "1s",
    duration: __ENV.DURATION || "75s",
    preAllocatedVUs: 10,
    maxVUs: 100,
  };
}

export const options = {
  discardResponseBodies: true,   // headers (Idempotent-Replayed) are still there
  tags: { point: __ENV.POINT || "none", phase: __ENV.PHASE || "measured" },
  scenarios,
};

// event_id of event i: <RUN_ID>-0000-4000-8000-<i as 12 hex digits>. A valid UUID v4 shape, and the index can be read
// back from the last block in SQL, which is how sql/audit.sql finds missing events.
const eventId = (i) => `${RUN_ID}-0000-4000-8000-${i.toString(16).padStart(12, "0")}`;

export function events() {
  const i = exec.scenario.iterationInTest;   // arrival slot 0, 1, 2, ... = the event index
  if (i >= N) return;                        // DURATION is a bit longer than N / RATE; the extra slots send nothing
  sent.add(1);
  const body = JSON.stringify({
    event_id: eventId(i),
    type: "c3.crash",
    occurred_at: new Date().toISOString(),
    schema_version: 1,
    payload: { n: i },
  });
  const params = { headers: { "content-type": "application/json", authorization: `Bearer ${API_KEY}` }, timeout: "10s" };
  const t0 = Date.now();
  let n = 0;
  let last = 0;
  for (;;) {
    n++;
    const res = http.post(`${BASE_URL}/v1/events`, body, params);
    last = res.status;
    if (res.status === 202) {
      respOk.add(1);
      if (res.headers["Idempotent-Replayed"] === "true") replayed.add(1);
      if (n > 1) { retried.add(1); recoverMs.add(Date.now() - t0); }
      return;
    }
    // 400 / 401 / 422: retrying the same body can never help. It would be a bug in this script, not a crash effect.
    if (res.status >= 400 && res.status < 500 && res.status !== 409) { attempts.add(1, { kind: String(res.status) }); break; }
    attempts.add(1, { kind: res.status === 0 ? "network" : res.status === 409 || res.status === 503 ? String(res.status) : "other" });
    if (Date.now() - t0 > RETRY_MAX_MS) break;
    // Back off a little: 409 means "wait for the TTL", so there is no point asking 4 times a second.
    sleep(res.status === 409 ? 1 : 0.25);
  }
  gaveUp.add(1);
  if (last === 503) respFail.add(1);
  else respOther.add(1);
}

export function config() {
  const k = exec.scenario.iterationInTest;
  const t = CONFIG_TENANTS[k % CONFIG_TENANTS.length];
  // A small change every time; the version goes up by one on every PUT anyway (no-op PUTs included).
  const res = http.put(`${ADMIN_URL}/v1/admin/tenants/${t}/config`, JSON.stringify({ config: { rate_limit_per_s: 1 + (k % 1000) } }), {
    headers: { "content-type": "application/json", authorization: `Bearer ${ADMIN_KEY}` },
    timeout: "10s",
  });
  configPut.add(1, { status: String(res.status) });
}
