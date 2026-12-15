// C11: Registry unavailable - the load of one trial
// ONE k6 script for every trial. It sends events through two REAL ingest-api processes that are both warm (they
// looked up their writer schema id before the outage), so whatever changes during a trial comes from the registry
// outage that run.sh starts and ends, not from the load:
//
//   main    constant RATE events/s to the warm API A (writes events/v2) for the whole trial (DURATION). It must not
//           notice the outage at all: encoding needs no registry once the id is cached.
//   newid   NEWID_RATE events/s to the warm API N (writes events/v1) from NEWID_START_S for NEWID_S seconds, i.e. in the
//           middle of the outage. These records carry a writer schema id the warm sink has NEVER seen, so the warm
//           sink needs the registry for them (the "warm consumer, new id" case).
//
// Event ids: main i -> <RUN_ID>-0000-4000-8000-<i in 12 hex>, newid i -> <RUN_ID>-0000-4000-8001-<i>. (run.sh's own
// probes against the cold API use -8002-.) One trial = one RUN_ID, so trials never share keys.
//
//   RUN_ID (8 hex), API_KEY, BASE_URL (API A), NEWID_URL (API N), RATE, DURATION, NEWID_RATE, NEWID_START_S, NEWID_S,
//   OUTAGE (tag only: down | hang | stop), PHASE, PRE_VUS, MAX_VUS
//
// The API has idempotency off (C11 is not about it), so the client retries only on a network error or a 503, for up
// to RETRY_MAX_S. Response-class counters (resp_202 / resp_503 / resp_other) count the FINAL outcome of each event and
// are read by loadtests/k6/analyze.py (--ok-code 202).
import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter } from "k6/metrics";

const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const API_KEY = __ENV.API_KEY || "";
const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
const NEWID_URL = __ENV.NEWID_URL || "http://localhost:8030";
const RETRY_MAX_MS = Number(__ENV.RETRY_MAX_S || 30) * 1000;
const NEWID_RATE = Number(__ENV.NEWID_RATE || 5);
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!API_KEY) throw new Error("API_KEY is required");

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");
// Events started, by target (main | newid). Every one should end up in Postgres exactly once.
const sent = new Counter("c11_sent");
// Attempts that did not end the event (network error, 503, other), by target and kind. Prediction: 0 for both
// targets in every outage kind, because both APIs are warm.
const attempts = new Counter("c11_attempts");

const scenarios = {
  main: {
    executor: "constant-arrival-rate",
    exec: "main",
    rate: Number(__ENV.RATE || 200),
    timeUnit: "1s",
    duration: __ENV.DURATION || "110s",
    // A request takes a few ms, so few VUs are busy at once. maxVUs only covers a slow moment;
    // dropped_iterations > 0 still makes the trial invalid.
    preAllocatedVUs: Number(__ENV.PRE_VUS || 20),
    maxVUs: Number(__ENV.MAX_VUS || 200),
    gracefulStop: "40s",
    tags: { target: "main" },
  },
};
if (NEWID_RATE > 0) {
  scenarios.newid = {
    executor: "constant-arrival-rate",
    exec: "newid",
    rate: NEWID_RATE,
    timeUnit: "1s",
    startTime: `${Number(__ENV.NEWID_START_S || 50)}s`,
    duration: `${Number(__ENV.NEWID_S || 10)}s`,
    preAllocatedVUs: 5,
    maxVUs: 50,
    gracefulStop: "40s",
    tags: { target: "newid" },
  };
}

export const options = {
  discardResponseBodies: true,
  tags: { outage: __ENV.OUTAGE || "none", phase: __ENV.PHASE || "measured" },
  scenarios,
};

const eventId = (block, i) => `${RUN_ID}-0000-4000-${block}-${i.toString(16).padStart(12, "0")}`;

function send(url, target, id, i) {
  sent.add(1, { target });
  const body = JSON.stringify({
    event_id: id,
    type: "c11.event",
    occurred_at: new Date().toISOString(),
    schema_version: 1,
    payload: { n: i, target },
  });
  const params = { headers: { "content-type": "application/json", authorization: `Bearer ${API_KEY}` }, timeout: "10s" };
  const t0 = Date.now();
  let last = 0;
  for (;;) {
    const res = http.post(`${url}/v1/events`, body, params);
    last = res.status;
    if (res.status === 202) { respOk.add(1, { target }); return; }
    // 4xx: the same body can never pass. It would be a bug in this script, not an effect of the experiment.
    if (res.status >= 400 && res.status < 500) { attempts.add(1, { target, kind: String(res.status) }); break; }
    attempts.add(1, { target, kind: res.status === 0 ? "network" : String(res.status) });
    if (Date.now() - t0 > RETRY_MAX_MS) break;
    sleep(0.25);
  }
  if (last === 503) respFail.add(1, { target });
  else respOther.add(1, { target });
}

export function main() {
  const i = exec.scenario.iterationInTest; // arrival slot 0, 1, 2, ... of this scenario = the event index
  send(BASE_URL, "main", eventId("8000", i), i);
}

export function newid() {
  const i = exec.scenario.iterationInTest;
  send(NEWID_URL, "newid", eventId("8001", i), i);
}
