// C14: The correctness tax - k6 script for POST /v1/events
// ONE script for all four API arms and for both prefills of the drain test. The arm (Redis dedup on/off, Avro/JSON) is
// decided by how run.sh starts the API, so what k6 sends is byte-for-byte the same kind of request in every arm. It is
// the K1 request (random uuid, about 500 B), so the all_off arm can be read next to K1.
//
//   MODE         step (default): open model, RATE req/s for DURATION. This is the step test.
//                prefill: exactly N_EVENTS requests as fast as PREFILL_VUS can send them. Only used to fill a topic
//                for the drain test; its latency is not a result.
//   VARIANT      arm name (tag only, so Grafana can split the arms)
//   RATE, DURATION, API_KEY, PAD, PRE_VUS, MAX_VUS, PHASE as in K1
//
// resp_202 / resp_503 / resp_other are read by loadtests/k6/analyze.py (--ok-code 202).
import http from "k6/http";
import { Counter } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:8000";
const API_KEY = __ENV.API_KEY;
const MODE = __ENV.MODE || "step";
const RATE = Number(__ENV.RATE || 2000);
const PAD = "x".repeat(Number(__ENV.PAD || 300));
if (MODE !== "step" && MODE !== "prefill") throw new Error("MODE must be step or prefill");

const resp202 = new Counter("resp_202");
const resp503 = new Counter("resp_503");
const respOther = new Counter("resp_other"); // 4xx, 500, or status 0 (timeout / connection error)

const scenario = MODE === "prefill"
  ? {
      // A fixed number of events, closed model: here I care about how many records end up in the topic, not the rate.
      executor: "shared-iterations",
      iterations: Number(__ENV.N_EVENTS || 1000000),
      vus: Number(__ENV.PREFILL_VUS || 300),
      maxDuration: "60m",
    }
  : {
      // Open model: k6 keeps offering RATE even when the API gets slow, otherwise the knee would hide itself.
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: __ENV.DURATION || "45s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 500),
      maxVUs: Number(__ENV.MAX_VUS || 3000),
    };

export const options = {
  discardResponseBodies: true, // I never read the 202 body; copying it would only cost generator CPU
  tags: {
    exp: "C14",
    variant: __ENV.VARIANT || "manual",
    offered_rate: MODE === "prefill" ? "prefill" : String(RATE),
    phase: __ENV.PHASE || "measured",
  },
  summaryTrendStats: ["avg", "min", "med", "max", "p(50)", "p(90)", "p(95)", "p(99)", "p(99.9)"],
  scenarios: { ingest: scenario },
};

export function setup() {
  if (!API_KEY) throw new Error("API_KEY env var is missing (run.sh sets it)");
}

// uuid v4 without an import. Random on purpose: random ids are what makes the unique index expensive.
function uuidv4() {
  const hex = "0123456789abcdef";
  let s = "";
  for (let i = 0; i < 36; i++) {
    if (i === 8 || i === 13 || i === 18 || i === 23) s += "-";
    else if (i === 14) s += "4";
    else if (i === 19) s += hex[8 + Math.floor(Math.random() * 4)];
    else s += hex[Math.floor(Math.random() * 16)];
  }
  return s;
}

const headers = { "Content-Type": "application/json", Authorization: "Bearer " + API_KEY };

export default function () {
  const body = JSON.stringify({
    event_id: uuidv4(), // unique per request: every 202 is one new idempotency key, one record and one row
    type: "order.created",
    occurred_at: new Date().toISOString(),
    schema_version: 1,
    payload: { user: "u" + Math.floor(Math.random() * 1e6), data: PAD },
  });
  const res = http.post(BASE + "/v1/events", body, {
    headers,
    timeout: __ENV.REQ_TIMEOUT || "10s",
    responseCallback: http.expectedStatuses(202),
  });
  if (res.status === 202) resp202.add(1);
  else if (res.status === 503) resp503.add(1);
  else respOther.add(1);
}
