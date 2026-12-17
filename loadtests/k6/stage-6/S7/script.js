// S7 Redis resharding under load: TENANTS tenants, each sending RATE_PER_TENANT events/s (above its limit), through
// the ingest-api processes of BASE_URLS (round robin). run.sh changes the Redis rings at fixed times during the run;
// every request is tagged with the window it falls in, so the summary has p99 and status counts per window:
//   steady (0 .. ADD_AT), after_add (ADD_AT .. ADD_AT + WINDOW_S), between, after_remove (REMOVE_AT .. + WINDOW_S), tail
//
// Env: BASE_URLS, KEYS (comma list, one API key per tenant, in tenant order), RATE_PER_TENANT (12), DURATION_S (165),
// ADD_AT_S (30), REMOVE_AT_S (105), WINDOW_S (15), SUMMARY (path of the JSON summary).
import http from "k6/http";
import exec from "k6/execution";
import { Counter, Trend } from "k6/metrics";

const urls = (__ENV.BASE_URLS || "http://localhost:8001,http://localhost:8002").split(",");
const keys = (__ENV.KEYS || "").split(",").filter(Boolean);
if (keys.length === 0) throw new Error("KEYS is required (run.sh seeds the tenants)");
const RATE = Number(__ENV.RATE_PER_TENANT || 12);
const DURATION_S = Number(__ENV.DURATION_S || 165);
const ADD_AT = Number(__ENV.ADD_AT_S || 30), REMOVE_AT = Number(__ENV.REMOVE_AT_S || 105), WIN = Number(__ENV.WINDOW_S || 15);

// one metric per window and status class: k6 reports tagged submetrics only when a threshold names them
const WINDOWS = ["steady", "after_add", "between", "after_remove", "tail"];
const CLASSES = ["accepted", "limited", "other_4xx", "server_5xx", "error"];
const latency = Object.fromEntries(WINDOWS.map((w) => [w, new Trend(`s7_latency_${w}`, true)]));
const status = Object.fromEntries(WINDOWS.map((w) => [w, Object.fromEntries(CLASSES.map((c) => [c, new Counter(`s7_${w}_${c}`)]))]));

export const options = {
  discardResponseBodies: true,
  scenarios: {
    load: {
      executor: "constant-arrival-rate",
      rate: keys.length * RATE,
      timeUnit: "1s",
      duration: `${DURATION_S}s`,
      preAllocatedVUs: 200,
      maxVUs: 1500,
    },
  },
  summaryTrendStats: ["count", "p(50)", "p(95)", "p(99)", "max"],
  thresholds: {}, // run.sh reads the numbers; no pass/fail here
};

function windowOf(t) {
  if (t < ADD_AT) return "steady";
  if (t < ADD_AT + WIN) return "after_add";
  if (t < REMOVE_AT) return "between";
  if (t < REMOVE_AT + WIN) return "after_remove";
  return "tail";
}

const t0 = Date.now();
export default function () {
  const i = exec.scenario.iterationInTest;
  const key = keys[i % keys.length]; // round robin: every tenant gets RATE per second on average
  const w = windowOf((Date.now() - t0) / 1000);
  const body = JSON.stringify({ event_id: `${exec.vu.idInTest}-${i}-${Date.now()}`, type: "s7.reshard", occurred_at: new Date().toISOString(), schema_version: 1, payload: { i } });
  const res = http.post(`${urls[i % urls.length]}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` },
    timeout: "10s",
  });
  const cls = res.status === 202 || res.status === 200 ? "accepted" : res.status === 429 ? "limited"
    : res.status >= 500 ? "server_5xx" : res.status >= 400 ? "other_4xx" : "error";
  latency[w].add(res.timings.duration);
  status[w][cls].add(1);
}

export function handleSummary(data) {
  const out = { windows: {} };
  for (const w of WINDOWS) {
    const m = data.metrics[`s7_latency_${w}`];
    const row = (out.windows[w] = m ? { requests: m.values.count, p50_ms: m.values["p(50)"], p95_ms: m.values["p(95)"], p99_ms: m.values["p(99)"], max_ms: m.values.max } : { requests: 0 });
    for (const c of CLASSES) row[c] = data.metrics[`s7_${w}_${c}`] ? data.metrics[`s7_${w}_${c}`].values.count : 0;
  }
  out.dropped_iterations = data.metrics.dropped_iterations ? data.metrics.dropped_iterations.values.count : 0;
  return { [__ENV.SUMMARY || "s7-summary.json"]: JSON.stringify(out, null, 2) };
}
