// C5: Redis loss and failure policy
// ONE k6 script for every cell (fault x policy). One pass is a steady stream with two kinds of requests:
//
//   new     a first attempt: event i, never sent before                          (RETRY_EVERY-1 of every RETRY_EVERY slots)
//   retry   a client retry: exactly the same event (same event_id, same body) as a new event sent RETRY_LAG_S earlier
//                                                                                   (1 of every RETRY_EVERY slots)
//
// The retries are what turns a lost Redis key into a duplicate: a retry is stopped by the API only if the key of its
// original is still in Redis AND the API can reach Redis when the retry arrives. run.sh breaks Redis in the middle
// of the pass (FLUSHALL, kill, latency) and this script just keeps sending the same stream.
//
//   RATE          requests per second (open model: the rate does NOT slow down when the server slows down)
//   DURATION      e.g. 90s
//   RETRY_EVERY   5 -> every 5th slot is a retry (20 % of the traffic)
//   RETRY_LAG_S   10 -> a retry re-sends the new event of RETRY_LAG_S x RATE slots earlier. RETRY_LAG_S x RATE must be a
//                 multiple of RETRY_EVERY, so the slot it points at is always a "new" slot. During the first
//                 RETRY_LAG_S seconds the retry slots have nothing to retry yet and send nothing
//   RUN_ID        8 hex chars, the first block of every event_id. One cell = one RUN_ID, so cells never share keys
//   BASE_MS       epoch ms of the first occurred_at. Event i has occurred_at = BASE_MS + i ms (same in the retry)
//   FAULT, POLICY tags (flush | kill | slow | timeout, open | closed) so Grafana can split the cells
//   FAULT_AT_S, DURING_S   only for the "window" tag (before | during | after), counted from the start of k6. run.sh
//                 starts the fault FAULT_AT_S after the API saw the first request, so the tag is off by the k6
//                 start-up only (well under 1 s). The server-side counters in cells.tsv are split at the real times
//   API_KEY       bearer key of the one tenant
//   PHASE         measured | probe
//
// Response-class counters (resp_202 / resp_503 / resp_other) are read by loadtests/k6/analyze.py (--ok-code 202).
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";

const RATE = Number(__ENV.RATE || 1000);
const RETRY_EVERY = Number(__ENV.RETRY_EVERY || 5);
const LAG = Number(__ENV.RETRY_LAG_S || 10) * RATE;   // in slots
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const BASE_MS = Number(__ENV.BASE_MS || 0);
const API_KEY = __ENV.API_KEY || "";
const FAULT_AT_MS = Number(__ENV.FAULT_AT_S || 30) * 1000;
const DURING_MS = Number(__ENV.DURING_S || 30) * 1000;
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!(BASE_MS > 0)) throw new Error("BASE_MS must be an epoch in ms");
if (!API_KEY) throw new Error("API_KEY is required");
if (RETRY_EVERY < 2 || LAG % RETRY_EVERY !== 0) throw new Error("RETRY_LAG_S x RATE must be a multiple of RETRY_EVERY (>= 2)");

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");   // 4xx, 5xx other than 503, and status 0 (timeout / connection error)
// Split by kind, so run.sh can check "no loss" (every new event that got a 202 must be stored) and see how many
// first attempts were refused (policy closed). All are tagged with the window too, for Grafana.
const newSent = new Counter("c5_new_sent");
const newOk = new Counter("c5_new_ok");
const newRefused = new Counter("c5_new_refused");     // 503 on a first attempt: the client was told "try again"
const retrySent = new Counter("c5_retry_sent");
const retryOk = new Counter("c5_retry_ok");
const retryRefused = new Counter("c5_retry_refused");
// "Idempotent-Replayed: true" = the API answered from Redis and produced nothing. A retry WITHOUT it that still got
// a 202 was produced again: the client cannot tell the difference from the status code, only from this header.
const replayed = new Counter("c5_replayed");

export const options = {
  discardResponseBodies: true,
  tags: { fault: __ENV.FAULT || "none", policy: __ENV.POLICY || "none", phase: __ENV.PHASE || "measured" },
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: __ENV.DURATION || "90s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 100),
      maxVUs: Number(__ENV.MAX_VUS || 1000),   // dropped_iterations > 0 = part of the stream was never sent: invalid cell
    },
  },
};

// event_id of event i: <RUN_ID>-0000-4000-8000-<i as 12 hex digits>, a valid UUID v4 shape, deterministic, so the
// retry of event j is byte-for-byte the same request as its first attempt.
const eventId = (i) => `${RUN_ID}-0000-4000-8000-${i.toString(16).padStart(12, "0")}`;
const bodyOf = (i) =>
  JSON.stringify({ event_id: eventId(i), type: "c5.redis", occurred_at: new Date(BASE_MS + i).toISOString(), schema_version: 1, payload: { n: i } });

function windowNow() {
  const t = exec.instance.currentTestRunDuration;   // ms since k6 started
  if (t < FAULT_AT_MS) return "before";
  return t < FAULT_AT_MS + DURING_MS ? "during" : "after";
}

export default function () {
  // Slot i is sent about i/RATE seconds after the start, so "RETRY_LAG_S x RATE slots earlier" is RETRY_LAG_S seconds.
  const i = exec.scenario.iterationInTest;
  const isRetry = i % RETRY_EVERY === RETRY_EVERY - 1;
  const target = isRetry ? i - (RETRY_EVERY - 1) - LAG : i;   // i-(RETRY_EVERY-1) is the first slot of this group: a new slot
  if (target < 0) return;                                     // nothing to retry yet
  const kind = isRetry ? "retry" : "new";
  const window = windowNow();
  const tags = { kind, window };
  const res = http.post(`${__ENV.BASE_URL || "http://localhost:8000"}/v1/events`, bodyOf(target), {
    headers: { "content-type": "application/json", authorization: `Bearer ${API_KEY}` },
    timeout: "15s",
    tags,
  });
  (isRetry ? retrySent : newSent).add(1, tags);
  if (res.status === 202) {
    respOk.add(1, tags);
    (isRetry ? retryOk : newOk).add(1, tags);
    if (res.headers["Idempotent-Replayed"] === "true") replayed.add(1, tags);
  } else if (res.status === 503) {
    respFail.add(1, tags);
    (isRetry ? retryRefused : newRefused).add(1, tags);
  } else respOther.add(1, tags);
}
