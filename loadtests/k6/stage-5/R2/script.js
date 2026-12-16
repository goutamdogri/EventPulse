// R2 Noisy neighbor flood: normal tenants at a steady rate for the whole run, plus the variant's extra tenant in the
// middle. ONE script for all variants (VARIANT picks what the extra tenant does).
//
//   VARIANT         baseline | flood-off | flood-on | payload | cardinality
//                   flood-*: r2_flood at FLOOD_RPS (the server decides whether limits are on: run.sh restarts it)
//                   payload: r2_heavy at HEAVY_RPS (= its limit) with ~3.5 KB bodies (under the 4 KB cap)
//                   cardinality: r2_heavy at HEAVY_RPS with a NEW event type on every request
//   DURATION, FLOOD_START, FLOOD_DURATION   e.g. 90s, 20s, 60s
//   NORMAL_RPS, FLOOD_RPS, HEAVY_RPS        requests/s (open model: they do not slow down when the server does)
//   R2_NORMAL_KEYS (comma list, one tenant each), R2_FLOOD_KEY, R2_HEAVY_KEY   (run.sh seeds them)
//
// Every request is tagged class=normal|extra, tenant=..., and window=pre|flood|post (from the time since the test
// started). The thresholds below exist only to make k6 put those sub-metrics into the summary JSON: run.sh reads
// http_req_duration{class:normal,window:flood} from there. They never fail a run.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const VARIANT = __ENV.VARIANT || "baseline";
const BASE_URL = __ENV.BASE_URL || "http://localhost:8001";
const secs = (s) => Number(String(s).replace(/s$/, ""));
const FLOOD_START_MS = secs(__ENV.FLOOD_START || "20s") * 1000;
const FLOOD_END_MS = FLOOD_START_MS + secs(__ENV.FLOOD_DURATION || "60s") * 1000;
const normalKeys = (__ENV.R2_NORMAL_KEYS || "").split(",").filter(Boolean);
if (normalKeys.length === 0) throw new Error("R2_NORMAL_KEYS is empty (run.sh seeds the tenants)");

// Response classes for the shared analyze.py (totals over both classes; run.sh reads the class:extra sub-counts).
const respOk = new Counter("resp_202");
const respFail = new Counter("resp_429");
const respOther = new Counter("resp_other");
// A normal tenant should never get anything but 202: this counts the exceptions (429, 5xx, timeouts).
const normalNot202 = new Counter("r2_normal_not202");

const scenarios = {};
normalKeys.forEach((_, i) => {
  scenarios[`normal_${i}`] = {
    executor: "constant-arrival-rate",
    rate: Number(__ENV.NORMAL_RPS || 40),
    timeUnit: "1s",
    duration: __ENV.DURATION || "90s",
    preAllocatedVUs: 20,
    maxVUs: 200,
    exec: "normal",
    env: { IDX: String(i) },
  };
});
const extraRate = { "flood-off": __ENV.FLOOD_RPS, "flood-on": __ENV.FLOOD_RPS, payload: __ENV.HEAVY_RPS, cardinality: __ENV.HEAVY_RPS }[VARIANT];
if (extraRate) {
  scenarios.extra = {
    executor: "constant-arrival-rate",
    rate: Number(extraRate),
    timeUnit: "1s",
    startTime: __ENV.FLOOD_START || "20s",
    duration: __ENV.FLOOD_DURATION || "60s",
    preAllocatedVUs: 100,
    maxVUs: 2000, // dropped_iterations > 0 = k6 could not keep up: discard the run
    exec: "extra",
  };
}

const thresholds = {};
for (const w of ["pre", "flood", "post"]) thresholds[`http_req_duration{class:normal,window:${w}}`] = ["p(99)>=0"];
for (const c of ["resp_202", "resp_429"]) thresholds[`${c}{class:extra}`] = ["count>=0"];

export const options = {
  scenarios,
  thresholds,
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max", "count"],
  tags: { variant: VARIANT, phase: __ENV.PHASE || "measured" },
};

function windowNow() {
  const t = exec.instance.currentTestRunDuration; // ms since the test started
  return t < FLOOD_START_MS ? "pre" : t < FLOOD_END_MS ? "flood" : "post";
}

function send(key, cls, tenant, type, payload) {
  const body = JSON.stringify({ event_id: uuidv4(), type, occurred_at: new Date().toISOString(), schema_version: 1, payload });
  const tags = { class: cls, tenant, window: windowNow() };
  const res = http.post(`${BASE_URL}/v1/events`, body, { headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` }, tags });
  if (res.status === 202) respOk.add(1, { class: cls });
  else if (res.status === 429) respFail.add(1, { class: cls });
  else respOther.add(1, { class: cls });
  if (cls === "normal" && res.status !== 202) normalNot202.add(1);
}

export function normal() {
  const i = Number(__ENV.IDX);
  send(normalKeys[i], "normal", `r2_n${i}`, "r2.normal", { n: Math.floor(Math.random() * 1000) });
}

const pad = "x".repeat(3500); // body ~3.6 KB with the envelope, under max_payload_bytes 4096

export function extra() {
  if (VARIANT === "payload") send(__ENV.R2_HEAVY_KEY, "extra", "r2_heavy", "r2.heavy", { data: pad });
  // a type never seen before = a new (tenant, type) key in every processor window it lands in
  else if (VARIANT === "cardinality") send(__ENV.R2_HEAVY_KEY, "extra", "r2_heavy", `r2.card.${__ENV.RUN_ID || "x"}.${exec.scenario.iterationInTest}`, { n: 1 });
  else send(__ENV.R2_FLOOD_KEY, "extra", "r2_flood", "r2.flood", { n: 1 });
}
