// R8 Cache penetration: a flood of requests with API keys that do not exist, next to one legitimate tenant.
//
//   PATTERN=random  every bad key is new (an attacker guessing): the cache can never have seen it
//   PATTERN=repeat  the same POOL bad keys over and over (a misconfigured client, a leaked old key)
//   BAD_RATE        bad requests/s;  LEGIT_RATE  the legitimate tenant's requests/s (R8_KEY)
//   VARIANT         only a tag (neg | noneg: run.sh sets AUTH_NEG_TTL_MS on the node)
//
// Bad keys look exactly like real ones (epk_ + 43 base64url characters), so nothing can reject them by shape.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const URL = __ENV.BASE_URL || "http://localhost:8001";
const KEY = __ENV.R8_KEY;
if (!KEY) throw new Error("R8_KEY missing (run.sh seeds the tenant)");
const PATTERN = __ENV.PATTERN || "random";
const POOL = Number(__ENV.POOL || 50);

// for the shared analyzer: 401 = the bad key was rejected (the expected answer), 503 = the key store gave up
const resp401 = new Counter("resp_401");
const resp503 = new Counter("resp_503");
const respOther = new Counter("resp_other");
const legitOk = new Counter("r8_legit_202");
const legitBad = new Counter("r8_legit_not202");

export const options = {
  tags: { variant: __ENV.VARIANT || "unknown", pattern: PATTERN },
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max", "count"],
  thresholds: {
    "http_req_duration{scenario:legit}": ["p(99)>=0"],
    "http_req_duration{scenario:bad}": ["p(99)>=0"],
  },
  scenarios: {
    bad: { executor: "constant-arrival-rate", exec: "bad", rate: Number(__ENV.BAD_RATE || 1500), timeUnit: "1s", duration: __ENV.DURATION || "60s", preAllocatedVUs: 100, maxVUs: 1000 },
    legit: { executor: "constant-arrival-rate", exec: "legit", rate: Number(__ENV.LEGIT_RATE || 200), timeUnit: "1s", duration: __ENV.DURATION || "60s", preAllocatedVUs: 20, maxVUs: 200 },
  },
};

// 43 base64url characters from a uuid (deterministic per index for the repeat pool)
function fakeKey(seed) {
  const hex = seed.replace(/-/g, "");
  return `epk_${(hex + hex).slice(0, 43)}`;
}
const POOL_KEYS = Array.from({ length: POOL }, (_, i) => fakeKey(`r8bad${String(i).padStart(4, "0")}`.padEnd(32, "0")));

function post(key) {
  const body = JSON.stringify({ event_id: uuidv4(), type: "r8.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: 1 } });
  return http.post(`${URL}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` },
    timeout: "5s",
    responseCallback: http.expectedStatuses(202, 401),
  });
}

export function bad() {
  const key = PATTERN === "repeat" ? POOL_KEYS[exec.scenario.iterationInTest % POOL] : fakeKey(uuidv4());
  const res = post(key);
  if (res.status === 401) resp401.add(1);
  else if (res.status === 503) resp503.add(1);
  else respOther.add(1);
}

export function legit() {
  const res = post(KEY);
  if (res.status === 202) legitOk.add(1);
  else legitBad.add(1);
}
