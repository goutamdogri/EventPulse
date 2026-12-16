// R12 Clock skew: ONE tenant at a constant rate, strictly alternating between the two ingest nodes in URLS, so each
// node gets RATE / 2. VARIANT and ALG are only tags here; run.sh starts the nodes with the clock and skew of the run.
//
//   URLS       node base URLs, node A first (run.sh: http://localhost:8001,http://localhost:8002; B = the skewed one)
//   RATE       requests/s offered, both nodes together (open model)
//   DURATION   e.g. 30s
//   R12_KEY    the tenant's API key (run.sh seeds it)
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const URLS = (__ENV.URLS || "http://localhost:8001,http://localhost:8002").split(",");
const KEY = __ENV.R12_KEY;
if (!KEY) throw new Error("R12_KEY missing (run.sh seeds the tenant)");

// for the shared analyze.py: 202 = admitted, 429 = limited, other = anything else
const respOk = new Counter("resp_202");
const respFail = new Counter("resp_429");
const respOther = new Counter("resp_other");
// per node: admitted and offered (A = URLS[0], B = URLS[1])
const okA = new Counter("r12_ok_a");
const okB = new Counter("r12_ok_b");
const sentA = new Counter("r12_sent_a");
const sentB = new Counter("r12_sent_b");

export const options = {
  tags: { variant: __ENV.VARIANT || "unknown", alg: __ENV.ALG || "token" },
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max", "count"],
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 1000),
      timeUnit: "1s",
      duration: __ENV.DURATION || "30s",
      preAllocatedVUs: 100,
      maxVUs: 500,
    },
  },
};

export default function () {
  const i = exec.scenario.iterationInTest % URLS.length;
  const body = JSON.stringify({ event_id: uuidv4(), type: "r12.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: 1 } });
  const res = http.post(`${URLS[i]}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${KEY}` },
    timeout: "5s",
    tags: { node: i === 0 ? "A" : "B" },
  });
  (i === 0 ? sentA : sentB).add(1);
  if (res.status === 202) {
    respOk.add(1);
    (i === 0 ? okA : okB).add(1);
  } else if (res.status === 429) respFail.add(1);
  else respOther.add(1);
}
