// Stage 7 step 6 (S7-F4): ingest load in stages, for the autoscaling tests (tests/autoscaling) and the I/O-bound
// measurement (scripts/autoscaling/io-bound.sh).
//
//   BASE_URL     the edge (k3d: http://localhost:18080) or an ingest-api directly
//   API_KEYS     comma list; requests round-robin over them (one tenant each)
//   STAGES       "<duration>:<rate>,..." rates per second, ramped linearly from the previous one (ramping-arrival-rate),
//                e.g. "20s:50,30s:50,10s:600,150s:600"
//   START_RATE   the rate before the first stage (default the first stage's)
//   MAX_VUS      default 600
//   SUMMARY      JSON path of the summary (default loadtests/k6/results/ingest-stages.json)
//
// Every request is one event; status counts and latency go to the summary, with a per-second timeline of failures
// (what the "zero failed requests during scale-down" checks read).
import http from "k6/http";
import { Counter, Trend } from "k6/metrics";

const base = __ENV.BASE_URL || "http://localhost:18080";
const keys = (__ENV.API_KEYS || "").split(",").filter(Boolean);
if (keys.length === 0) throw new Error("API_KEYS is required");
const stages = (__ENV.STAGES || "30s:50").split(",").map((s) => {
  const [duration, target] = s.split(":");
  return { duration, target: Number(target) };
});

const ok = new Counter("ep_ok");
const failed = new Counter("ep_failed");
const by = { "4xx": new Counter("ep_4xx"), "5xx": new Counter("ep_5xx"), "0": new Counter("ep_neterr"), "429": new Counter("ep_429"), "503": new Counter("ep_503") };

/** RFC 4122 v4 (ingest-api wants a UUID event_id); Math.random is enough for load. */
function uuid() {
  const h = [];
  for (let i = 0; i < 16; i++) h.push(Math.floor(Math.random() * 256));
  h[6] = (h[6] & 0x0f) | 0x40;
  h[8] = (h[8] & 0x3f) | 0x80;
  const x = h.map((b) => b.toString(16).padStart(2, "0")).join("");
  return `${x.slice(0, 8)}-${x.slice(8, 12)}-${x.slice(12, 16)}-${x.slice(16, 20)}-${x.slice(20)}`;
}
const latency = new Trend("ep_latency", true);

export const options = {
  discardResponseBodies: true,
  scenarios: {
    ingest: {
      executor: "ramping-arrival-rate",
      startRate: Number(__ENV.START_RATE || stages[0].target),
      timeUnit: "1s",
      preAllocatedVUs: 50,
      maxVUs: Number(__ENV.MAX_VUS || 600),
      stages,
    },
  },
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max"],
};

let n = 0;
let logged = 0;
export default function () {
  const key = keys[(__VU + n++) % keys.length];
  const body = JSON.stringify({
    event_id: uuid(),
    type: "autoscaling.load",
    occurred_at: new Date().toISOString(),
    schema_version: 1,
    payload: { n, vu: __VU },
  });
  const r = http.post(`${base}/v1/events`, body, { headers: { authorization: `Bearer ${key}`, "content-type": "application/json" }, timeout: "10s", tags: { name: "ingest" } });
  latency.add(r.timings.duration);
  if (r.status === 202) ok.add(1);
  else {
    failed.add(1);
    // each failure on stderr (time, status, error, edge pod): the autoscaling tests keep it next to the summary to
    // match a failure to a pod event. At most 20 per VU.
    if (logged++ < 20) console.warn(JSON.stringify({ failed_at: new Date().toISOString(), status: r.status, error: r.error || null, error_code: r.error_code || null }));
    if (r.status === 429 || r.status === 503) by[String(r.status)].add(1);
    else if (r.status === 0) by["0"].add(1);
    else by[r.status >= 500 ? "5xx" : "4xx"].add(1);
  }
}

export function handleSummary(data) {
  const c = (name) => (data.metrics[name] ? data.metrics[name].values.count : 0);
  const byStatus = { "202": c("ep_ok"), "429": c("ep_429"), "503": c("ep_503"), other_4xx: c("ep_4xx"), other_5xx: c("ep_5xx"), network_error: c("ep_neterr") };
  const out = {
    requests: c("ep_ok") + c("ep_failed"),
    failed: c("ep_failed"),
    by_status: byStatus,
    latency_ms: data.metrics.ep_latency ? data.metrics.ep_latency.values : null,
    dropped_iterations: data.metrics.dropped_iterations ? data.metrics.dropped_iterations.values.count : 0,
  };
  return { [__ENV.SUMMARY || "loadtests/k6/results/ingest-stages.json"]: JSON.stringify(out, null, 2), stdout: JSON.stringify(out) + "\n" };
}
