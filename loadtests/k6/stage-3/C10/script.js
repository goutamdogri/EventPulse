// C10: Schema compatibility - the live part
// ONE k6 script for every live trial. It only sends events through the real ingest-api. What differs between the
// variants is set by run.sh: which schema version the API WRITES with and which reader schema each of the two
// consumer-sinks READS with. So the load is identical in every variant, and any difference in what the sinks store
// or dead-letter comes from the schemas.
//
// Event i (i = 0 .. N_EVENTS-1) is sent once by arrival slot i, event_id = <RUN_ID>-0000-4000-8000-<i in 12 hex>,
// payload {"n": i}. The API never sets the v2 field `source` (it has no input for it), so a v2 record carries
// source = null.
//
//   N_EVENTS      events of the trial (run.sh: RATE x SEND_S). The spare arrival slots after N_EVENTS send nothing
//   RUN_ID        8 hex chars, the first block of every event_id. One trial = one RUN_ID, so trials never share keys
//   VARIANT       tag only (new-data | old-data | rename-reader), so Grafana can split the trials
//   RATE, DURATION, API_KEY, BASE_URL, PHASE, PRE_VUS, MAX_VUS
//
// The API has idempotency off here (C10 is not about it), so the client only retries on a network error or a 503.
// Response-class counters (resp_202 / resp_503 / resp_other) are read by loadtests/k6/analyze.py (--ok-code 202).
// They count the FINAL outcome of each event, not single attempts.
import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter } from "k6/metrics";

const N = Number(__ENV.N_EVENTS || 6000);
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const API_KEY = __ENV.API_KEY || "";
const RETRY_MAX_MS = Number(__ENV.RETRY_MAX_S || 30) * 1000;
const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!API_KEY) throw new Error("API_KEY is required");

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");
// Events started. Every one of them should end up in Postgres once, or (rename-reader, sink b) in sink b's DLQ.
const sent = new Counter("c10_sent");
// Attempts that did not end the event (network error, 503, other). Should stay 0: nothing in C10 touches the API path.
const attempts = new Counter("c10_attempts");

export const options = {
  discardResponseBodies: true,
  tags: { variant: __ENV.VARIANT || "none", phase: __ENV.PHASE || "measured" },
  scenarios: {
    events: {
      executor: "constant-arrival-rate",
      exec: "events",
      rate: Number(__ENV.RATE || 200),
      timeUnit: "1s",
      duration: __ENV.DURATION || "35s",
      // A request takes a few ms, so few VUs are busy at once. maxVUs only covers a slow moment;
      // dropped_iterations > 0 still makes the trial invalid.
      preAllocatedVUs: Number(__ENV.PRE_VUS || 20),
      maxVUs: Number(__ENV.MAX_VUS || 200),
      gracefulStop: "40s",
    },
  },
};

const eventId = (i) => `${RUN_ID}-0000-4000-8000-${i.toString(16).padStart(12, "0")}`;

export function events() {
  const i = exec.scenario.iterationInTest; // arrival slot 0, 1, 2, ... = the event index
  if (i >= N) return;
  sent.add(1);
  const body = JSON.stringify({
    event_id: eventId(i),
    type: "c10.event",
    occurred_at: new Date().toISOString(),
    schema_version: 1,
    payload: { n: i },
  });
  const params = { headers: { "content-type": "application/json", authorization: `Bearer ${API_KEY}` }, timeout: "10s" };
  const t0 = Date.now();
  let last = 0;
  for (;;) {
    const res = http.post(`${BASE_URL}/v1/events`, body, params);
    last = res.status;
    if (res.status === 202) { respOk.add(1); return; }
    // 4xx: the same body can never pass. It would be a bug in this script, not an effect of the experiment.
    if (res.status >= 400 && res.status < 500) { attempts.add(1, { kind: String(res.status) }); break; }
    attempts.add(1, { kind: res.status === 0 ? "network" : String(res.status) });
    if (Date.now() - t0 > RETRY_MAX_MS) break;
    sleep(0.25);
  }
  if (last === 503) respFail.add(1);
  else respOther.add(1);
}
