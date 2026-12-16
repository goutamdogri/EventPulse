// R5 Hot tenant key and token leasing: ONE tenant at a constant rate, round-robin over the ingest nodes in URLS.
// VARIANT (direct | leaseN) and PHASE (B | C) are only tags here; run.sh starts the nodes in the right mode.
//
//   URLS       comma-separated node base URLs (run.sh: http://localhost:8001,http://localhost:8002)
//   RATE       requests/s offered, all nodes together (open model)
//   DURATION   e.g. 40s
//   R5_KEY     the tenant's API key (run.sh seeds it)
//
// Part C kills one node mid-run. A request that cannot connect (status 0) is sent ONCE to the next node, as a load
// balancer would after a failed health check: the offered rate stays RATE and the dead node's share goes to the
// survivor. Each re-send is counted in r5_rerouted.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const URLS = (__ENV.URLS || "http://localhost:8001,http://localhost:8002").split(",");
const KEY = __ENV.R5_KEY;
if (!KEY) throw new Error("R5_KEY missing (run.sh seeds the tenant)");

// for the shared analyze.py: 202 = admitted, 429 = limited, other = anything else (errors after a re-send)
const respOk = new Counter("resp_202");
const respFail = new Counter("resp_429");
const respOther = new Counter("resp_other");
const rerouted = new Counter("r5_rerouted");

export const options = {
  tags: { variant: __ENV.VARIANT || "unknown", phase: __ENV.PHASE || "B" },
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max", "count"],
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 2400),
      timeUnit: "1s",
      duration: __ENV.DURATION || "40s",
      preAllocatedVUs: 200,
      maxVUs: 1000,
    },
  },
};

function send(url) {
  const body = JSON.stringify({ event_id: uuidv4(), type: "r5.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: 1 } });
  return http.post(`${url}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${KEY}` },
    timeout: "5s",
    tags: { node: url.slice(-4) },
  });
}

export default function () {
  const i = exec.scenario.iterationInTest % URLS.length;
  let res = send(URLS[i]);
  if (res.status === 0 && URLS.length > 1) {
    rerouted.add(1);
    res = send(URLS[(i + 1) % URLS.length]);
  }
  if (res.status === 202) respOk.add(1);
  else if (res.status === 429) respFail.add(1);
  else respOther.add(1);
}
