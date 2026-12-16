// R3 Redis failure and failover: steady load from two tenants while run.sh kills the Redis primary.
// ONE script for every policy (the server's LIMITER_FAILURE_POLICY is the variable; POLICY here is only a tag).
//
//   POLICY          open | closed | local (tag)
//   DURATION        e.g. 105s
//   KILL_AT         seconds after the start when run.sh kills the primary (for the window tag)
//   FAULT_WINDOW    seconds after KILL_AT tagged window=fault (detection 3 s + promotion + reconnect fit in 15 s)
//   HOT_RPS         r3_hot's rate (4x its limit: its bucket is always empty, every extra 202 shows)
//   GOOD_RPS        r3_good's rate (well within its limit)
//   R3_HOT_KEY, R3_GOOD_KEY
//
// Every request is counted in r3_status{tenant, s, window} (s = 202 | 429 | 503 | other). The thresholds only make k6
// write those sub-counts (and the good tenant's latency per window) into the summary JSON that run.sh reads.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const POLICY = __ENV.POLICY || "unknown";
const BASE_URL = __ENV.BASE_URL || "http://localhost:8001";
const KILL_MS = Number(__ENV.KILL_AT || 30) * 1000;
const FAULT_END_MS = KILL_MS + Number(__ENV.FAULT_WINDOW || 15) * 1000;
const KEYS = { hot: __ENV.R3_HOT_KEY, good: __ENV.R3_GOOD_KEY };
if (!KEYS.hot || !KEYS.good) throw new Error("R3_HOT_KEY / R3_GOOD_KEY missing (run.sh seeds them)");

// for the shared analyze.py (totals of both tenants)
const respOk = new Counter("resp_202");
const respFail = new Counter("resp_429");
const respOther = new Counter("resp_other");
const status = new Counter("r3_status");

const scenario = (rate, tenant) => ({
  executor: "constant-arrival-rate",
  rate: Number(rate),
  timeUnit: "1s",
  duration: __ENV.DURATION || "105s",
  preAllocatedVUs: 50,
  maxVUs: 1000, // during the first failed calls a request can wait up to the Redis timeouts; dropped_iterations must stay 0
  exec: "send",
  env: { TENANT: tenant },
});

const thresholds = {};
for (const t of ["hot", "good"]) {
  thresholds[`r3_status{tenant:${t}}`] = ["count>=0"];
  for (const s of ["202", "429", "503", "other"]) {
    thresholds[`r3_status{tenant:${t},s:${s}}`] = ["count>=0"];
    for (const w of ["pre", "fault", "after"]) thresholds[`r3_status{tenant:${t},s:${s},window:${w}}`] = ["count>=0"];
  }
  for (const w of ["pre", "fault", "after"]) thresholds[`http_req_duration{tenant:${t},window:${w}}`] = ["p(99)>=0"];
}

export const options = {
  scenarios: { hot: scenario(__ENV.HOT_RPS || 200, "hot"), good: scenario(__ENV.GOOD_RPS || 20, "good") },
  thresholds,
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max", "count"],
  tags: { policy: POLICY, phase: __ENV.PHASE || "measured" },
};

function windowNow() {
  const t = exec.instance.currentTestRunDuration;
  return t < KILL_MS ? "pre" : t < FAULT_END_MS ? "fault" : "after";
}

export function send() {
  const tenant = __ENV.TENANT;
  const window = windowNow();
  const body = JSON.stringify({ event_id: uuidv4(), type: "r3.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { t: tenant } });
  const res = http.post(`${BASE_URL}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${KEYS[tenant]}` },
    tags: { tenant, window },
    timeout: "5s",
  });
  const s = res.status === 202 || res.status === 429 || res.status === 503 ? String(res.status) : "other";
  status.add(1, { tenant, s, window });
  if (res.status === 202) respOk.add(1);
  else if (res.status === 429) respFail.add(1);
  else respOther.add(1);
}
