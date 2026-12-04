// S5-F10 (step 7): N normal tenants at NORMAL_RPS each + one flood tenant at FLOOD_MULTIPLIER x its limit.
//
//   scripts/seed-isolation-tenants.sh 5 200 20      # tenants, limits, keys -> .run/isolation-tenants.env
//   set -a; . .run/isolation-tenants.env; set +a
//   k6 run loadtests/k6/multi-tenant.js             # BASE_URL(S), NORMAL_RPS, FLOOD_MULTIPLIER, DURATION, ...
//
// Env: BASE_URLS (comma list, round-robin per request; default BASE_URL or http://localhost:8000), NORMAL_KEYS
// (comma list: one tenant each), FLOOD_KEY, FLOOD_RATE (its limit, for the multiplier), NORMAL_RPS (40),
// FLOOD_MULTIPLIER (50), DURATION (60s), FLOOD_START (10s), FLOOD_DURATION (40s), VARIANT (rate | big_payload |
// high_cardinality: the flood tenant's requests; the last two stay WITHIN its rate), HONOR_RETRY_AFTER=1 (clients
// back off with lib/retry-after.js), SUMMARY (JSON path, default loadtests/k6/results/multi-tenant-summary.json).
// Every request is tagged tenant=<name>; handleSummary writes per-tenant p50/p95/p99 and status counts.
import http from "k6/http";
import { Counter, Trend } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";
import { postWithRetry } from "./lib/retry-after.js";

const urls = (__ENV.BASE_URLS || __ENV.BASE_URL || "http://localhost:8000").split(",");
const normalKeys = (__ENV.NORMAL_KEYS || "").split(",").filter(Boolean);
const floodKey = __ENV.FLOOD_KEY || "";
const NORMAL_RPS = Number(__ENV.NORMAL_RPS || 40);
const FLOOD_RATE = Number(__ENV.FLOOD_RATE || 20);
const FLOOD_MULTIPLIER = Number(__ENV.FLOOD_MULTIPLIER || 50);
const VARIANT = __ENV.VARIANT || "rate";
const HONOR = __ENV.HONOR_RETRY_AFTER === "1";
if (normalKeys.length === 0 || !floodKey) throw new Error("NORMAL_KEYS and FLOOD_KEY are required (scripts/seed-isolation-tenants.sh)");

const latency = new Trend("ep_tenant_latency", true);
const statuses = new Counter("ep_tenant_status");

const scenarios = {};
normalKeys.forEach((_, i) => {
  scenarios[`normal_${i}`] = {
    executor: "constant-arrival-rate",
    rate: NORMAL_RPS,
    timeUnit: "1s",
    duration: __ENV.DURATION || "60s",
    preAllocatedVUs: 20,
    maxVUs: 200,
    exec: "normal",
    env: { IDX: String(i) },
    tags: { tenant: `normal_${i}` },
  };
});
// big_payload / high_cardinality: the same tenant within its rate (what the limiter does NOT bound: payload size is
// capped by max_payload_bytes, key cardinality not at all in Stage 5).
const floodRate = VARIANT === "rate" ? FLOOD_RATE * FLOOD_MULTIPLIER : FLOOD_RATE;
scenarios.flood = {
  executor: "constant-arrival-rate",
  rate: floodRate,
  timeUnit: "1s",
  startTime: __ENV.FLOOD_START || "10s",
  duration: __ENV.FLOOD_DURATION || "40s",
  preAllocatedVUs: 100,
  maxVUs: 2000,
  exec: "flood",
  tags: { tenant: "flood" },
};

export const options = {
  scenarios,
  discardResponseBodies: true,
  summaryTrendStats: ["p(50)", "p(95)", "p(99)", "max", "count"],
  thresholds: thresholds(),
};

// k6 reports a tagged sub-metric only when a threshold names it: one per tenant for latency and per (tenant, status).
function thresholds() {
  const t = {};
  for (const tenant of [...normalKeys.map((_, i) => `normal_${i}`), "flood"]) {
    t[`ep_tenant_latency{tenant:${tenant}}`] = tenant === "flood" ? ["p(99)>=0"] : ["p(99)<1000"];
    for (const s of ["202", "413", "429", "503"]) t[`ep_tenant_status{tenant:${tenant},status:${s}}`] = ["count>=0"];
  }
  return t;
}

let n = 0;
const url = () => `${urls[n++ % urls.length]}/v1/events`;
const pad1k = "x".repeat(1000);

function send(key, tenant, payload) {
  const body = JSON.stringify({ event_id: uuidv4(), type: "isolation.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload });
  const params = { headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` }, tags: { tenant } };
  const res = HONOR ? postWithRetry(url(), body, params, { maxRetries: 3 }).res : http.post(url(), body, params);
  statuses.add(1, { tenant, status: String(res.status) });
  if (res.status === 202) latency.add(res.timings.duration, { tenant });
}

export function normal() {
  const i = Number(__ENV.IDX);
  send(normalKeys[i], `normal_${i}`, { n: Math.floor(Math.random() * 1000) });
}

export function flood() {
  if (VARIANT === "big_payload") send(floodKey, "flood", { data: pad1k.repeat(3) }); // ~3 KB, under the 4 KB cap
  else if (VARIANT === "high_cardinality") send(floodKey, "flood", { user: uuidv4(), session: uuidv4(), n: Math.random() });
  else send(floodKey, "flood", { n: 1 });
}

export function handleSummary(data) {
  const out = { generated_at: new Date().toISOString(), variant: VARIANT, normal_rps: NORMAL_RPS, flood_rate: floodRate, tenants: {} };
  for (const [name, m] of Object.entries(data.metrics)) {
    let t = name.match(/^ep_tenant_latency\{tenant:(.+)\}$/);
    if (t) (out.tenants[t[1]] ??= {}).latency_ms = m.values;
    t = name.match(/^ep_tenant_status\{tenant:(.+),status:(\d+)\}$/);
    if (t) ((out.tenants[t[1]] ??= {}).statuses ??= {})[t[2]] = m.values.count;
  }
  const path = __ENV.SUMMARY || "loadtests/k6/results/multi-tenant-summary.json";
  return { [path]: JSON.stringify(out, null, 2), stdout: `${JSON.stringify(out.tenants, null, 2)}\n` };
}
