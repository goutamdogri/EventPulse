// C4: Dedup window expiry
// ONE k6 script for every pass. Every pass sends THE SAME N events: event number i always gets the same event_id and
// exactly the same body, so a later pass is a real replay. Whether the API stops it depends only on whether the
// Redis key of that event is still inside its window (IDEM_TTL_S) when the copy arrives, and that is what run.sh controls.
//
//   RATE        target requests per second (open model: the rate does NOT slow down when the server slows down)
//   DURATION    e.g. 102s. RATE x DURATION must be >= N_EVENTS, otherwise the pass does not send every event
//   N_EVENTS    how many distinct events one pass sends (100000). Iterations past N_EVENTS send nothing.
//   RUN_ID      8 hex chars, the first block of every event_id. One repeat = one RUN_ID, so repeats never share keys
//   BASE_MS     epoch ms of the first occurred_at. Event i has occurred_at = BASE_MS + i ms (same in every pass)
//   STEP        first | replay-in-window | replay-expired | replay-rearmed   (tag, so Grafana can split the passes)
//   API_KEY     bearer key of the one tenant
//   PHASE       measured | probe
//
// Response-class counters (resp_202 / resp_503 / resp_other) are read by loadtests/k6/analyze.py (--ok-code 202).
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";

const N = Number(__ENV.N_EVENTS || 100000);
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const BASE_MS = Number(__ENV.BASE_MS || 0);
const STEP = __ENV.STEP || "none";
const API_KEY = __ENV.API_KEY || "";
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!(BASE_MS > 0)) throw new Error("BASE_MS must be an epoch in ms (the same for every pass of a repeat)");
if (!API_KEY) throw new Error("API_KEY is required");

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");   // 4xx, 5xx other than 503, and status 0 (timeout / connection error)
// The API answers a copy whose key is still in Redis with the original 202 plus "Idempotent-Replayed: true".
// After the key expired the answer is a plain 202 (the API thinks the event is new). Counting the header in k6 gives
// a client-side count next to the server's ep_idem_requests_total{result="replayed"}: the client cannot tell
// "stopped at the API" from "accepted again" by the status code, only by this header.
const replayed = new Counter("c4_replayed");
const sent = new Counter("c4_sent");           // events really sent (iterations past N send nothing)

export const options = {
  discardResponseBodies: true,
  tags: { step: STEP, phase: __ENV.PHASE || "measured" },
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 1000),
      timeUnit: "1s",
      duration: __ENV.DURATION || "102s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 100),
      maxVUs: Number(__ENV.MAX_VUS || 1000),   // dropped_iterations > 0 = some events were never sent: the pass is invalid
    },
  },
};

// event_id of event i: <RUN_ID>-0000-4000-8000-<i as 12 hex digits>. A valid UUID v4 shape (version 4, variant 8),
// so @IsUUID() accepts it, and deterministic, so every pass sends the same ids. The Redis key is then
// idem:<tenant>:<event_id>, so run.sh can count the keys of one repeat with SCAN on "idem:<tenant>:<RUN_ID>-*".
const eventId = (i) => `${RUN_ID}-0000-4000-8000-${i.toString(16).padStart(12, "0")}`;

export default function () {
  // 0, 1, 2, ... across all VUs: each index is used once per pass, and index i is sent about i/RATE seconds after
  // the start of the pass. So the time between two passes is (almost) the same for every event, and that time is
  // what decides "inside the window" or "expired".
  const i = exec.scenario.iterationInTest;
  if (i >= N) return;
  const body = JSON.stringify({
    event_id: eventId(i),
    type: "c4.window",
    occurred_at: new Date(BASE_MS + i).toISOString(),
    schema_version: 1,
    payload: { n: i },
  });
  const res = http.post(`${__ENV.BASE_URL || "http://localhost:8000"}/v1/events`, body, {
    headers: { "content-type": "application/json", authorization: `Bearer ${API_KEY}` },
    timeout: "15s",
  });
  sent.add(1);
  if (res.status === 202) {
    respOk.add(1);
    if (res.headers["Idempotent-Replayed"] === "true") replayed.add(1);
  } else if (res.status === 503) respFail.add(1);
  else respOther.add(1);
}
