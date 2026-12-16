// R4 Redis latency: one tenant at a constant rate while run.sh slows Redis down behind Toxiproxy.
// ONE script for every cell; VARIANT (tight | none) and LEVEL (ms or blackhole) are only tags here.
//
//   RATE       requests/s (open model: k6 keeps sending at this rate however slow the API gets, so slowness turns
//              into requests in flight, not into fewer requests: Little's Law, N = rate x time in the system)
//   DURATION   e.g. 40s
//   R4_KEY     the tenant's API key (run.sh seeds it)
//
// A request waits at most 10 s (k6 `timeout`). A timeout is counted in r4_timeouts and as resp_other.
import http from "k6/http";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const BASE_URL = __ENV.BASE_URL || "http://localhost:8001";
const KEY = __ENV.R4_KEY;
if (!KEY) throw new Error("R4_KEY missing (run.sh seeds the tenant)");

// for the shared analyze.py: 202 = accepted, 503 = shed by the node guard (or closed policies), other = the rest
const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");
const timeouts = new Counter("r4_timeouts");

export const options = {
  tags: { variant: __ENV.VARIANT || "unknown", level: String(__ENV.LEVEL || "0"), phase: __ENV.PHASE || "measured" },
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max", "count"],
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 200),
      timeUnit: "1s",
      duration: __ENV.DURATION || "40s",
      preAllocatedVUs: 200,
      // 200 req/s x 10 s timeout = 2000 requests can be waiting at once in the blackhole cells; above that k6 drops
      // iterations (reported, and expected only there)
      maxVUs: 3000,
    },
  },
};

export default function () {
  const body = JSON.stringify({ event_id: uuidv4(), type: "r4.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: 1 } });
  const res = http.post(`${BASE_URL}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${KEY}` },
    timeout: "10s",
  });
  if (res.status === 202) respOk.add(1);
  else if (res.status === 503) respFail.add(1);
  else {
    respOther.add(1);
    if (res.error_code === 1050) timeouts.add(1); // k6: request timeout
  }
}
