// C14: The correctness tax - k6 script for the outbox part, PUT /v1/admin/tenants/:id/config
// The outbox is not on the event path: only a config change writes an outbox row. So this part loads admin-api.
// The request is the same in all three arms; run.sh changes how admin-api is started (outbox on/off) and whether the
// relay runs.
//
//   MODE       rate: open model, RATE req/s for DURATION. For the latency comparison (well below saturation).
//              max:  closed model, VUS clients sending back to back for DURATION. For the maximum PUT rate.
//   N_TENANTS  the tenants run.sh seeded (c14-t0000 ...). A random one per request, so the SELECT ... FOR UPDATE on the
//              tenant row is rarely contended and I do not measure lock waits on one row.
//
// resp_200 / resp_503 / resp_other are read by loadtests/k6/analyze.py (--ok-code 200).
import http from "k6/http";
import { Counter } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:8020";
const API_KEY = __ENV.API_KEY;
const MODE = __ENV.MODE || "rate";
const N_TENANTS = Number(__ENV.N_TENANTS || 1000);
if (MODE !== "rate" && MODE !== "max") throw new Error("MODE must be rate or max");

const resp200 = new Counter("resp_200");
const resp503 = new Counter("resp_503");
const respOther = new Counter("resp_other");

const scenario = MODE === "max"
  ? { executor: "constant-vus", vus: Number(__ENV.VUS || 50), duration: __ENV.DURATION || "60s" }
  : {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 300),
      timeUnit: "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: 100,
      maxVUs: 500,
    };

export const options = {
  discardResponseBodies: true,
  tags: {
    exp: "C14",
    variant: __ENV.VARIANT || "manual",
    pass: MODE,
    phase: __ENV.PHASE || "measured",
    // Without this every tenant id would become its own time series in Prometheus.
    name: "PUT /v1/admin/tenants/:id/config",
  },
  summaryTrendStats: ["avg", "min", "med", "max", "p(50)", "p(90)", "p(95)", "p(99)", "p(99.9)"],
  scenarios: { puts: scenario },
};

export function setup() {
  if (!API_KEY) throw new Error("API_KEY env var is missing (run.sh sets it)");
}

export default function () {
  const t = "c14-t" + String(Math.floor(Math.random() * N_TENANTS)).padStart(4, "0");
  const body = JSON.stringify({ config: { rate_limit_per_s: 1 + Math.floor(Math.random() * 1000), retention_days: 30 } });
  const res = http.put(`${BASE}/v1/admin/tenants/${t}/config`, body, {
    headers: { "content-type": "application/json", authorization: "Bearer " + API_KEY },
    tags: { name: "PUT /v1/admin/tenants/:id/config" },
    timeout: "10s",
  });
  if (res.status === 200) resp200.add(1);
  else if (res.status === 503) resp503.add(1);
  else respOther.add(1);
}
