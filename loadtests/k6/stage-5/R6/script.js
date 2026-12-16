// R6 Cache stampede and mass expiry. run.sh starts the nodes with a 10 s config-cache TTL; this script only sends.
//
//   PART=H   one tenant (HOT_KEY) at HOT_RATE req/s, round-robin over the nodes in URLS
//   PART=M   COLD_TENANTS tenants (keys in COLD_KEYS_FILE, one per line) at COLD_RATE req/s together, round-robin
//            over the tenants (each gets COLD_RATE / COLD_TENANTS req/s) and alternating nodes per round, so every
//            tenant is read on both nodes
//   VARIANT  only a tag (naive | sf | sf-jitter | full)
//
// r6_slow counts requests slower than 15 ms: at this load a request is a few ms unless it waited for a cache load.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

const URLS = (__ENV.URLS || "http://localhost:8001,http://localhost:8002").split(",");
const PART = __ENV.PART || "H";
const HOT_KEY = __ENV.HOT_KEY || "";
const N = Number(__ENV.COLD_TENANTS || 200);
const COLD_KEYS = PART === "M" ? open(__ENV.COLD_KEYS_FILE).split("\n").filter((k) => k.length > 0).slice(0, N) : [];
if (PART === "H" && !HOT_KEY) throw new Error("HOT_KEY missing (run.sh seeds it)");
if (PART === "M" && COLD_KEYS.length < N) throw new Error(`need ${N} keys in COLD_KEYS_FILE, got ${COLD_KEYS.length}`);

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");
const slow = new Counter("r6_slow");

export const options = {
  tags: { variant: __ENV.VARIANT || "unknown", part: PART },
  discardResponseBodies: true,
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "p(99.9)", "max", "count"],
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(PART === "H" ? __ENV.HOT_RATE || 1000 : __ENV.COLD_RATE || 500),
      timeUnit: "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: 100,
      maxVUs: 1000,
    },
  },
};

export default function () {
  const i = exec.scenario.iterationInTest;
  let key, url;
  if (PART === "H") {
    key = HOT_KEY;
    url = URLS[i % URLS.length];
  } else {
    key = COLD_KEYS[i % N];
    url = URLS[Math.floor(i / N) % URLS.length];
  }
  const body = JSON.stringify({ event_id: uuidv4(), type: "r6.k6", occurred_at: new Date().toISOString(), schema_version: 1, payload: { n: 1 } });
  const res = http.post(`${url}/v1/events`, body, {
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` },
    timeout: "5s",
  });
  if (res.status === 202) respOk.add(1);
  else if (res.status === 503) respFail.add(1);
  else respOther.add(1);
  if (res.timings.duration > 15) slow.add(1);
}
