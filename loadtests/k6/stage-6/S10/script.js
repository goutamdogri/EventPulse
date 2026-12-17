// S10 part "hot": one hot tenant sends HOT_SHARE of TOTAL_RPS events/s, the rest is spread round robin over the normal
// tenants. Requests go round robin to the ingest-api processes of BASE_URLS. run.sh changes the hot tenant's salting
// (K buckets) between runs; this script only offers the load and reports latency and status per tenant class.
// Env: BASE_URLS, HOT_KEY, NORMAL_KEYS (comma list), TOTAL_RPS (2000), HOT_SHARE (0.8), DURATION (90s), SUMMARY.
import http from "k6/http";
import exec from "k6/execution";
import { Counter, Trend } from "k6/metrics";

const urls = (__ENV.BASE_URLS || "http://localhost:8001,http://localhost:8002").split(",");
const hotKey = __ENV.HOT_KEY || "";
const normalKeys = (__ENV.NORMAL_KEYS || "").split(",").filter(Boolean);
if (!hotKey || normalKeys.length === 0) throw new Error("HOT_KEY and NORMAL_KEYS are required (run.sh seeds the tenants)");
const TOTAL = Number(__ENV.TOTAL_RPS || 2000), SHARE = Number(__ENV.HOT_SHARE || 0.8);
const hotRate = Math.round(TOTAL * SHARE), normalRate = Math.max(1, TOTAL - hotRate);

const CLASSES = ["hot", "normal"];
const STATUSES = ["accepted", "limited", "other_4xx", "server_5xx", "error"];
const latency = Object.fromEntries(CLASSES.map((c) => [c, new Trend(`s10_latency_${c}`, true)]));
const status = Object.fromEntries(CLASSES.map((c) => [c, Object.fromEntries(STATUSES.map((s) => [s, new Counter(`s10_${c}_${s}`)]))]));

const scenario = (rate, exec_) => ({ executor: "constant-arrival-rate", rate, timeUnit: "1s", duration: __ENV.DURATION || "90s", preAllocatedVUs: 100, maxVUs: 1500, exec: exec_ });
export const options = {
  discardResponseBodies: true,
  scenarios: { hot: scenario(hotRate, "hot"), normal: scenario(normalRate, "normal") },
  summaryTrendStats: ["count", "p(50)", "p(95)", "p(99)", "max"],
};

let n = 0;
function send(cls, key) {
  const i = exec.scenario.iterationInTest;
  const body = JSON.stringify({ event_id: `${cls}-${exec.vu.idInTest}-${i}-${Date.now()}`, type: "s10.load", occurred_at: new Date().toISOString(), schema_version: 1, payload: { i } });
  const res = http.post(`${urls[n++ % urls.length]}/v1/events`, body, { headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` }, timeout: "10s" });
  const s = res.status === 202 || res.status === 200 ? "accepted" : res.status === 429 ? "limited" : res.status >= 500 ? "server_5xx" : res.status >= 400 ? "other_4xx" : "error";
  latency[cls].add(res.timings.duration);
  status[cls][s].add(1);
}
export function hot() { send("hot", hotKey); }
export function normal() { send("normal", normalKeys[exec.scenario.iterationInTest % normalKeys.length]); }

export function handleSummary(data) {
  const out = { hot_rate: hotRate, normal_rate: normalRate };
  for (const c of CLASSES) {
    const m = data.metrics[`s10_latency_${c}`];
    out[`${c}_requests`] = m ? m.values.count : 0;
    out[`${c}_p99_ms`] = m ? m.values["p(99)"] : null;
    out[`${c}_max_ms`] = m ? m.values.max : null;
    for (const s of STATUSES) out[`${c}_${s}`] = data.metrics[`s10_${c}_${s}`] ? data.metrics[`s10_${c}_${s}`].values.count : 0;
  }
  out.dropped_iterations = data.metrics.dropped_iterations ? data.metrics.dropped_iterations.values.count : 0;
  return { [__ENV.SUMMARY || "s10-summary.json"]: JSON.stringify(out, null, 2) };
}
