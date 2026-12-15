// C8: Outbox failure modes
// The k6 side of C8 is only the STREAM OF ORDERED CHANGES: tenant config PUTs to the admin-api. Each accepted PUT is
// one transaction that bumps the tenant's version and inserts one outbox row (packages/outbox enqueue). What C8 is
// about happens after that, in the outbox-relay and at the consumer, and run.sh measures it (relay crashes, two
// relays, the order checker). k6 just has to keep a steady, known stream going while that happens.
//
// Open model (constant-arrival-rate): RATE PUTs/s for DURATION, whatever the relay is doing. Iteration i changes
// tenant (i mod TENANTS), so every tenant gets RATE / TENANTS changes per second, one every TENANTS / RATE s
// (10 tenants at 50/s = one change per tenant every 200 ms). No If-Match: two PUTs of one tenant that overlap are
// serialized by the row lock in the admin-api, and the version still goes up by one per accepted PUT.
//
// Env:
//   RATE          PUTs per second (default 50)
//   DURATION      e.g. 60s
//   TENANTS       tenants in the stream (default 10); run.sh creates them first: <TENANT_PREFIX>-t01 ...
//   TENANT_PREFIX unique per trial (fresh tenants: versions start at 1 in every trial)
//   ADMIN_KEY     the admin-api key (Authorization: Bearer)
//   PART, VARIANT, MOMENT   tags only (crash | multi; the crash point or the relay mode; steady | backlog)
//
// Response-class counters (resp_200 / resp_503 / resp_other) are read by loadtests/k6/analyze.py
// (--ok-code 200 --fail-code 503). A 503 would mean the admin-api could not commit (Postgres) or had no schema id.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";

const RATE = Number(__ENV.RATE || 50);
const DURATION = __ENV.DURATION || "60s";
const TENANTS = Number(__ENV.TENANTS || 10);
const TENANT_PREFIX = __ENV.TENANT_PREFIX || "";
const ADMIN_KEY = __ENV.ADMIN_KEY || "";
const BASE_URL = __ENV.BASE_URL || "http://localhost:8020";
if (!/^[A-Za-z0-9_.-]{1,40}$/.test(TENANT_PREFIX)) throw new Error("TENANT_PREFIX is required (letters, digits, _ . -)");
if (!ADMIN_KEY) throw new Error("ADMIN_KEY is required");
if (!(TENANTS >= 1 && TENANTS <= 99)) throw new Error("TENANTS must be 1..99");

const respOk = new Counter("resp_200");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");   // 400/401/404/412, other 5xx, and status 0 (no answer)
const puts = new Counter("c8_puts");           // one per PUT, tagged outcome = ok | unavailable | other

export const options = {
  discardResponseBodies: false,                 // the body is small; kept so a failure can be logged
  scenarios: {
    measured: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: Math.max(10, Math.ceil(RATE / 5)),   // a PUT takes a few ms: 20 % of the rate is plenty
      maxVUs: Math.max(50, RATE * 2),
      tags: { phase: "measured" },
    },
  },
  tags: {
    part: __ENV.PART || "na",
    variant: __ENV.VARIANT || "na",
    moment: __ENV.MOMENT || "na",
  },
  // dropped_iterations must stay 0: then the stream really was RATE/s and the relay saw a steady input.
  thresholds: { dropped_iterations: ["count==0"] },
};

const pad = (n) => (n < 10 ? `0${n}` : `${n}`);

export default function () {
  const i = exec.scenario.iterationInTest;
  const tenant = `${TENANT_PREFIX}-t${pad((i % TENANTS) + 1)}`;
  // A full config snapshot; rate_limit_per_s = i + 1 so every change is different (a no-op PUT would also be a new
  // version, but different values make a wrong final state visible).
  const body = JSON.stringify({ config: { rate_limit_per_s: i + 1 } });
  const res = http.put(`${BASE_URL}/v1/admin/tenants/${tenant}/config`, body, {
    headers: { "content-type": "application/json", authorization: `Bearer ${ADMIN_KEY}` },
    tags: { name: "PUT /v1/admin/tenants/:id/config" },
    timeout: "10s",
  });
  if (res.status === 200) {
    respOk.add(1);
    puts.add(1, { outcome: "ok" });
  } else if (res.status === 503) {
    respFail.add(1);
    puts.add(1, { outcome: "unavailable" });
  } else {
    respOther.add(1);
    puts.add(1, { outcome: "other" });
    if (Math.random() < 0.01) console.warn(`PUT ${tenant}: ${res.status} ${String(res.body).slice(0, 200)}`);
  }
}
