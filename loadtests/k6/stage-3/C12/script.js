// C12: Poison inside a batch
// ONE k6 script for every trial. It only fills the backlog: the consumer-sink is NOT running while k6 sends, so the
// events wait in Kafka and the sink later reads them in full chunks. What goes wrong (and how the sink isolates it)
// is set by run.sh on the sink, so the load is the same in every case and any difference comes from the strategy.
//
// Event i (i = 0 .. N_EVENTS-1) is sent once by arrival slot i. Every MARK_EVERY-th event (i % MARK_EVERY ==
// MARK_EVERY-1) carries the marker text MARK in its payload ({"n": i, "kind": "<MARK>"}); all the others are
// {"n": i, "kind": "healthy"}. The fault injector in the sink matches that text (FAULT_ERRORS ...:marker=<MARK>),
// so every write of a chunk that holds a marked row fails. MARK_EVERY=0 = no marked events (the clean case).
//
//   N_EVENTS     events of the trial (25,000 = 50 chunks of 500). The spare arrival slots after N_EVENTS send nothing
//   RUN_ID       8 hex chars, the first block of every event_id. One trial = one RUN_ID, so trials never share keys
//   MARK         c12poison; MARK_EVERY 500 / 50 / 10 = about 1 / 10 / 50 bad rows per chunk of 500
//   CASE, STRATEGY tags only, so Grafana can split the trials
//   RATE, DURATION, API_KEY, BASE_URL, PHASE, PRE_VUS, MAX_VUS
//
// The API has idempotency off (not what C12 is about), so the client only retries on a network error or a 503. A
// retry after a timeout can produce the same event twice; the sink's ON CONFLICT absorbs it and counts a duplicate.
//
// Response-class counters (resp_202 / resp_503 / resp_other) are read by loadtests/k6/analyze.py (--ok-code 202).
// They count the FINAL outcome of each event, not single attempts.
import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter } from "k6/metrics";

const N = Number(__ENV.N_EVENTS || 25000);
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const API_KEY = __ENV.API_KEY || "";
const MARK = __ENV.MARK || "";
const MARK_EVERY = Number(__ENV.MARK_EVERY || 0);
const RETRY_MAX_MS = Number(__ENV.RETRY_MAX_S || 30) * 1000;
const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!API_KEY) throw new Error("API_KEY is required");
if (MARK_EVERY > 0 && !/^[A-Za-z0-9_.-]{1,64}$/.test(MARK)) throw new Error("MARK_EVERY > 0 needs MARK (letters, digits, _ . -)");

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");
// Events started, by kind (healthy | marked). The marked count is the number of bad rows the sink must set aside.
const sent = new Counter("c12_sent");
// Attempts that did not end the event (network error, 503, other). Should stay near 0: nothing in C12 touches the API.
const attempts = new Counter("c12_attempts");

export const options = {
  discardResponseBodies: true,
  tags: { case: __ENV.CASE || "none", strategy: __ENV.STRATEGY || "none", phase: __ENV.PHASE || "measured" },
  scenarios: {
    events: {
      executor: "constant-arrival-rate",
      exec: "events",
      rate: Number(__ENV.RATE || 500),
      timeUnit: "1s",
      duration: __ENV.DURATION || "55s",
      // One request takes a few ms, so few VUs are busy at once. maxVUs only covers a slow moment;
      // dropped_iterations > 0 means some events were never sent (the trial's backlog is short).
      preAllocatedVUs: Number(__ENV.PRE_VUS || 50),
      maxVUs: Number(__ENV.MAX_VUS || 500),
      gracefulStop: "40s",
    },
  },
};

// event_id of event i: <RUN_ID>-0000-4000-8000-<i as 12 hex digits>. A valid UUID v4 shape, and the index can be read
// back from the last block in SQL (sql/audit.sql finds missing events that way).
const eventId = (i) => `${RUN_ID}-0000-4000-8000-${i.toString(16).padStart(12, "0")}`;
const kindOf = (i) => (MARK_EVERY > 0 && i % MARK_EVERY === MARK_EVERY - 1 ? MARK : "healthy");

export function events() {
  const i = exec.scenario.iterationInTest; // arrival slot 0, 1, 2, ... = the event index
  if (i >= N) return;
  const kind = kindOf(i);
  sent.add(1, { kind: kind === "healthy" ? "healthy" : "marked" });
  const body = JSON.stringify({
    event_id: eventId(i),
    type: "c12.event",
    occurred_at: new Date().toISOString(),
    schema_version: 1,
    payload: { n: i, kind },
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
