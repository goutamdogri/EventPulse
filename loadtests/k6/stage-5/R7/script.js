// R7 Stale configuration and lost invalidation. One tenant at RATE req/s (below its limit) on two nodes; at CHANGE_AT
// seconds a second scenario LOWERS the tenant's limit through admin-api. From then on, every response tells which
// config its node used:
//
//   RateLimit-Remaining > NEW_BURST  -> the node still uses the OLD limits (the new bucket can never hold more than
//                                       NEW_BURST tokens: the script clamps to burst on every call)
//
// Trends of epoch ms (their max / min are the interesting numbers, read by run.sh):
//   r7_change_epoch          when the admin PUT returned (the commit)
//   r7_old_epoch{node}       responses with old limits after the change: max = the last one = end of staleness
//   r7_429_epoch{node}       429s: min = the first one = the new limit biting
// Counters: r7_ok_after (202 after the change, both nodes), resp_202 / resp_429 / resp_other.
//
//   URLS, RATE, DURATION, CHANGE_AT (s), R7_KEY, ADMIN_URL, ADMIN_KEY, NEW_RATE, NEW_BURST, VARIANT (tag)
import http from "k6/http";
import exec from "k6/execution";
import { Counter, Trend } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const URLS = (__ENV.URLS || "http://localhost:8001,http://localhost:8002").split(",");
const KEY = __ENV.R7_KEY;
if (!KEY) throw new Error("R7_KEY missing (run.sh seeds the tenant)");
const CHANGE_AT = Number(__ENV.CHANGE_AT || 15);
const NEW_RATE = Number(__ENV.NEW_RATE || 100);
const NEW_BURST = Number(__ENV.NEW_BURST || 100);

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_429");
const respOther = new Counter("resp_other");
const okAfter = new Counter("r7_ok_after");
const changeEpoch = new Trend("r7_change_epoch");
const oldEpoch = new Trend("r7_old_epoch");
const denyEpoch = new Trend("r7_429_epoch");

const nodes = URLS.map((u) => u.slice(-4));
const thresholds = { r7_change_epoch: ["count>=1"] };
for (const n of nodes) {
  // per-node sub-metrics only appear in the summary when a threshold names them
  thresholds[`r7_old_epoch{node:${n}}`] = ["max>=0"];
  thresholds[`r7_429_epoch{node:${n}}`] = ["min>=0"];
}

export const options = {
  tags: { variant: __ENV.VARIANT || "unknown" },
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "min", "max", "p(50)", "p(99)", "count"],
  thresholds,
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      exec: "send",
      rate: Number(__ENV.RATE || 500),
      timeUnit: "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
    change: { executor: "shared-iterations", exec: "change", vus: 1, iterations: 1, startTime: `${CHANGE_AT}s`, maxDuration: "10s" },
  },
};

export function change() {
  const body = JSON.stringify({ rate_per_s: NEW_RATE, burst: NEW_BURST, max_payload_bytes: 4096, max_inflight: 10000, action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 });
  const res = http.put(`${__ENV.ADMIN_URL}/v1/admin/tenants/r7_t/limits`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${__ENV.ADMIN_KEY}` },
    tags: { name: "admin_change" },
    responseCallback: http.expectedStatuses(200, 201, 204),
  });
  if (res.status >= 200 && res.status < 300) changeEpoch.add(Date.now());
}

export function send() {
  const i = exec.scenario.iterationInTest;
  const url = URLS[i % URLS.length];
  const node = url.slice(-4);
  const body = JSON.stringify({ event_id: uuidv4(), type: "r7.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: 1 } });
  const res = http.post(`${url}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${KEY}` },
    timeout: "5s",
    tags: { node },
    responseCallback: http.expectedStatuses(202, 429),
  });
  const now = Date.now();
  const after = exec.scenario.startTime + CHANGE_AT * 1000 <= now;
  if (res.status === 202) {
    respOk.add(1);
    if (after) okAfter.add(1);
    const rem = Number(res.headers["Ratelimit-Remaining"]);
    if (after && rem > NEW_BURST) oldEpoch.add(now, { node });
  } else if (res.status === 429) {
    respFail.add(1);
    denyEpoch.add(now, { node });
  } else respOther.add(1);
}
