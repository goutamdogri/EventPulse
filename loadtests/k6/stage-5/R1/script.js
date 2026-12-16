// R1 Limiter algorithm comparison, part B: the same bursty traffic through POST /v1/events for every algorithm.
// ONE script for every variant; run.sh restarts the ingest-api with a different LIMITER_ALGORITHM between runs.
//
//   RATE        iterations per second at the PEAK of the square wave (run.sh: tenants x limit x FACTOR x 2)
//   DURATION    e.g. 60s (a whole number of 2 s cycles)
//   OFFSET_MS   where the 1 s "on" half starts after a wall-clock second. 500 = every burst covers the second half
//               of one limiter window and the first half of the next (the worst case for a fixed window)
//   ALGORITHM   fixed | sliding | token | sliding-log | off   (only a tag here: the server decides)
//   R1_KEYS     comma list of API keys, one tenant each (run.sh seeds them into .run/r1-tenants.env)
//   PHASE       measured (tag)
//
// Why the square wave is made inside the iteration and not with stages: k6 stages start whenever k6 starts, but the
// limiter windows start on wall-clock seconds (Redis TIME). Checking Date.now() in every iteration puts the bursts
// at the same place relative to the windows in every run. Iterations in the "off" half return without a request
// (they cost nothing, and dropped_iterations still shows if k6 itself could not keep up).
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const ALGORITHM = __ENV.ALGORITHM || "unknown";
const OFFSET_MS = Number(__ENV.OFFSET_MS || 500);
const BASE_URL = __ENV.BASE_URL || "http://localhost:8001";
const KEYS = (__ENV.R1_KEYS || "").split(",").filter(Boolean);
if (KEYS.length === 0) throw new Error("R1_KEYS is empty (run.sh seeds the tenants)");

// Response classes for the shared analyze.py: 202 = admitted, 429 = refused by the limiter, anything else = a problem.
const OK_CODE = 202;
const FAIL_CODE = 429;
const respOk = new Counter(`resp_${OK_CODE}`);
const respFail = new Counter(`resp_${FAIL_CODE}`);
const respOther = new Counter("resp_other");
// Per tenant, so a Grafana panel can show admitted/s per tenant against its limit (k6_r1_admitted_total{tenant}).
const admitted = new Counter("r1_admitted");

export const options = {
  // the bursts are short and dense: keep connections open instead of paying a handshake per request
  tags: { algorithm: ALGORITHM, phase: __ENV.PHASE || "measured" },
  discardResponseBodies: true,
  scenarios: {
    square: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 2000),
      timeUnit: "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: 200,
      maxVUs: 2000, // if dropped_iterations > 0 the generator is the bottleneck: discard the run
    },
  },
};

export default function () {
  const phase = (((Date.now() - OFFSET_MS) % 2000) + 2000) % 2000;
  if (phase >= 1000) return; // the "off" second
  const i = exec.scenario.iterationInTest % KEYS.length; // round robin: every tenant gets the same traffic
  const tenant = `r1_t${i}`;
  const body = JSON.stringify({ event_id: uuidv4(), type: "r1.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: i } });
  const res = http.post(`${BASE_URL}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${KEYS[i]}` },
    tags: { tenant },
  });
  if (res.status === OK_CODE) {
    respOk.add(1);
    admitted.add(1, { tenant });
  } else if (res.status === FAIL_CODE) respFail.add(1);
  else respOther.add(1);
}
