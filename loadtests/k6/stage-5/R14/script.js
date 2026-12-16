// R14 Client behavior after 429: a client population with a demand spike against ONE limited tenant, plus a quiet
// neighbor tenant on the same node. Each iteration is one EVENT the client wants delivered; how the client retries a
// 429 is the variable (CLIENT):
//
//   immediate      retry at once, no cap, until the event is DEADLINE_S old (a client that ignores Retry-After)
//   immediate-cap  retry at once, at most MAX_RETRIES times
//   honor          wait Retry-After exactly, at most MAX_RETRIES times
//   honor-jitter   wait Retry-After + uniform [0, 1 s) (lib/retry-after.js, the documented SDK rule), MAX_RETRIES
//
// Demand (open model, events/s): BASE_RATE for WARM, SPIKE_RATE for SPIKE, BASE_RATE for RECOVER. Retries are extra
// requests on top of the demand: requests / events = the amplification.
//
//   URL, R14_KEY (limited tenant), R14_NKEY (neighbor), NEIGHBOR_RATE, MAX_RETRIES, DEADLINE_S, MAX_VUS
import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter, Gauge, Trend } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";
import { isRetryable, retryDelayS } from "../../lib/retry-after.js";

const URL = `${__ENV.URL || "http://localhost:8001"}/v1/events`;
const KEY = __ENV.R14_KEY;
const NKEY = __ENV.R14_NKEY;
if (!KEY || !NKEY) throw new Error("R14_KEY / R14_NKEY missing (run.sh seeds the tenants)");
const CLIENT = __ENV.CLIENT || "honor-jitter";
if (!["immediate", "immediate-cap", "honor", "honor-jitter"].includes(CLIENT)) throw new Error(`unknown CLIENT ${CLIENT}`);
const BASE = Number(__ENV.BASE_RATE || 150);
const SPIKE = Number(__ENV.SPIKE_RATE || 600);
const WARM_S = Number(__ENV.WARM_S || 10);
const SPIKE_S = Number(__ENV.SPIKE_S || 30);
const RECOVER_S = Number(__ENV.RECOVER_S || 50);
const MAX_RETRIES = Number(__ENV.MAX_RETRIES || 3);
const DEADLINE_S = Number(__ENV.DEADLINE_S || 30);
const SPIKE_END_MS = (WARM_S + SPIKE_S) * 1000;

// for the shared analyze.py: every request of the limited tenant
const resp202 = new Counter("resp_202");
const resp429 = new Counter("resp_429");
const respOther = new Counter("resp_other");
// per event
const events = new Counter("r14_events");
const delivered = new Counter("r14_delivered");
const gaveUp = new Counter("r14_gave_up");
const attempts = new Trend("r14_attempts");
const eventMs = new Trend("r14_event_ms", true); // first attempt -> delivered
// requests per phase (offered load), 429s after the spike, and the time of the last 429 (ms since the scenario start)
const reqWarm = new Counter("r14_req_warm");
const reqSpike = new Counter("r14_req_spike");
const reqRecover = new Counter("r14_req_recover");
const recover429 = new Counter("r14_recover_429");
const last429 = new Gauge("r14_last_429_ms");
// the neighbor tenant: no retries, only its latency and failures
const nMs = new Trend("r14_neighbor_ms", true);
const nFail = new Counter("r14_neighbor_fail");

export const options = {
  tags: { client: CLIENT },
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max", "count"],
  scenarios: {
    clients: {
      executor: "ramping-arrival-rate",
      startRate: BASE,
      timeUnit: "1s",
      preAllocatedVUs: 500,
      maxVUs: Number(__ENV.MAX_VUS || 4000),
      stages: [
        { target: BASE, duration: `${WARM_S}s` },
        { target: SPIKE, duration: "1s" },
        { target: SPIKE, duration: `${SPIKE_S - 1}s` },
        { target: BASE, duration: "1s" },
        { target: BASE, duration: `${RECOVER_S - 1}s` },
      ],
    },
    neighbor: {
      executor: "constant-arrival-rate",
      exec: "neighbor",
      rate: Number(__ENV.NEIGHBOR_RATE || 50),
      timeUnit: "1s",
      duration: `${WARM_S + SPIKE_S + RECOVER_S}s`,
      preAllocatedVUs: 20,
      maxVUs: 200,
    },
  },
};

const params = (key) => ({ headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` }, timeout: "5s" });
const body = () => JSON.stringify({ event_id: uuidv4(), type: "r14.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: 1 } });

export default function () {
  const start = exec.scenario.startTime;
  const p = params(KEY);
  const b = body(); // the same event_id on every retry (idempotent)
  const first = Date.now();
  events.add(1);
  for (let n = 1; ; n++) {
    const res = http.post(URL, b, p);
    const el = Date.now() - start;
    (el < WARM_S * 1000 ? reqWarm : el < SPIKE_END_MS ? reqSpike : reqRecover).add(1);
    if (res.status === 202) resp202.add(1);
    else if (res.status === 429) {
      resp429.add(1);
      last429.add(el);
      if (el >= SPIKE_END_MS) recover429.add(1);
    } else respOther.add(1);

    if (res.status === 202) {
      delivered.add(1);
      attempts.add(n);
      eventMs.add(Date.now() - first);
      return;
    }
    const capped = CLIENT === "immediate" ? (Date.now() - first) / 1000 >= DEADLINE_S : n > MAX_RETRIES;
    if (!isRetryable(res) || capped) {
      gaveUp.add(1);
      attempts.add(n);
      return;
    }
    if (CLIENT === "honor") sleep(retryDelayS(res, 0));
    else if (CLIENT === "honor-jitter") sleep(retryDelayS(res, 1));
    // immediate, immediate-cap: no wait at all
  }
}

export function neighbor() {
  const res = http.post(URL, body(), params(NKEY));
  nMs.add(res.timings.duration);
  if (res.status !== 202) nFail.add(1);
}
