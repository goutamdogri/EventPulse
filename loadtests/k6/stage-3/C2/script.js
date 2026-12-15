// C2: Out-of-order and late events
// ONE k6 script for every variant. Every variant sends THE SAME dataset D of N events; only the ORDER in which they
// arrive (and, for the "held" variant, WHEN the late ones arrive) changes. So any difference in what gets stored is
// caused by arrival order, and nothing else.
//
// The dataset D (event i = 0 .. N-1). The same formulas are written in sql/verdict.sql, so Postgres can rebuild the
// expected dataset and compare it row by row with what was stored:
//   on-time event time  t(i) = BASE_MS - WINDOW_MS + floor(i * WINDOW_MS / N)     (the WINDOW_MS before the pass started)
//   late class          i % 10 == 0 -> 10 % of the events are "late"; (i / 10) % 3 picks 1 min, 1 h or 24 h
//   occurred_at(i)      t(i) - lateness of its class (0 for on-time events)
//   payload(i)          { n: i, key: i % KEYS, v: (i * 7919) % 10007 }   key = a "device"; v = its reading
// KEYS is 997 (a prime) on purpose: with 1000 keys every key whose number ends in 0 would get ONLY late events
// (i % 10 == 0 and i % 1000 == key go together), and the "latest value per key" query would be meaningless.
//
//   ORDER       ordered  = sorted by occurred_at (oldest first): arrival order == event-time order, the control
//               shuffled = a random permutation (seeded Fisher-Yates), late and on-time mixed
//   SUBSET      all | ontime | late. The "held" variant sends ontime first and late in a second pass after a real wait
//   SEED        seed of the shuffle (run.sh uses the repeat number, so every repeat is a different permutation)
//   N_EVENTS    size of D (100000)
//   WINDOW_MS   event-time span of the on-time events (default N/RATE seconds = the length of one pass)
//   KEYS        number of distinct keys in the payload (997)
//   RUN_ID      8 hex chars, the first block of every event_id. One variant of one repeat = one RUN_ID
//   BASE_MS     epoch ms taken by run.sh right before the pass. Fixed for both passes of "held"
//   VARIANT     ordered | shuffled | held   (tag only, so Grafana can split the variants)
//   RATE, DURATION, API_KEY, PHASE as in the other stage-3 scripts
//
// Response-class counters (resp_202 / resp_503 / resp_other) are read by loadtests/k6/analyze.py (--ok-code 202).
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";
import { SharedArray } from "k6/data";

const N = Number(__ENV.N_EVENTS || 100000);
const WINDOW_MS = Number(__ENV.WINDOW_MS || 100000);
const KEYS = Number(__ENV.KEYS || 997);
const ORDER = __ENV.ORDER || "shuffled";
const SUBSET = __ENV.SUBSET || "all";
const SEED = Number(__ENV.SEED || 1);
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const BASE_MS = Number(__ENV.BASE_MS || 0);
const API_KEY = __ENV.API_KEY || "";
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!(BASE_MS > 0)) throw new Error("BASE_MS must be an epoch in ms (the same for both passes of a variant)");
if (!API_KEY) throw new Error("API_KEY is required");
if (!["ordered", "shuffled"].includes(ORDER)) throw new Error("ORDER must be ordered or shuffled");
if (!["all", "ontime", "late"].includes(SUBSET)) throw new Error("SUBSET must be all, ontime or late");

const LATE_MS = [60000, 3600000, 86400000];
const LATE_NAME = ["1m", "1h", "24h"];
const lateClass = (i) => (i % 10 === 0 ? Math.floor(i / 10) % 3 : -1);   // -1 = on time
// Offset from BASE_MS. Only this relative value is needed to sort, so the order does not depend on when the pass runs.
const offsetMs = (i) => -WINDOW_MS + Math.floor((i * WINDOW_MS) / N) - (lateClass(i) < 0 ? 0 : LATE_MS[lateClass(i)]);

// The send order, built ONCE and shared read-only by all VUs (a SharedArray). A plain array would be rebuilt in the
// init code of every VU: 100,000 numbers x up to 1000 VUs is a lot of memory and start-up time on the k6 CPUs.
const SEND_ORDER = new SharedArray(`c2-${ORDER}-${SUBSET}-${SEED}-${N}-${WINDOW_MS}`, () => {
  const idx = [];
  for (let i = 0; i < N; i++) {
    const late = lateClass(i) >= 0;
    if (SUBSET === "all" || (SUBSET === "late") === late) idx.push(i);
  }
  if (ORDER === "ordered") {
    idx.sort((a, b) => offsetMs(a) - offsetMs(b) || a - b);   // ties (same ms) by index, so the order is deterministic
  } else {
    // mulberry32: a tiny seeded PRNG. Math.random() cannot be seeded, and I want a repeat to be re-runnable exactly.
    let s = SEED >>> 0;
    const rnd = () => {
      s = (s + 0x6d2b79f5) >>> 0;
      let t = s;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
    for (let k = idx.length - 1; k > 0; k--) {   // Fisher-Yates: every permutation equally likely
      const j = Math.floor(rnd() * (k + 1));
      const tmp = idx[k]; idx[k] = idx[j]; idx[j] = tmp;
    }
  }
  return idx;
});

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");   // 4xx (a 422 from the skew bounds would land here), other 5xx, timeouts
// Events really sent, tagged by late class (on_time | 1m | 1h | 24h), so the dashboard can check that every class
// was sent in full and in which pass.
const sent = new Counter("c2_sent");

export const options = {
  discardResponseBodies: true,
  tags: { variant: __ENV.VARIANT || ORDER, subset: SUBSET, phase: __ENV.PHASE || "measured" },
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 1000),
      timeUnit: "1s",
      duration: __ENV.DURATION || "102s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 100),
      maxVUs: Number(__ENV.MAX_VUS || 1000),   // dropped_iterations > 0 = some events were never sent: the run is invalid
    },
  },
};

// event_id of event i: <RUN_ID>-0000-4000-8000-<i as 12 hex digits>. A valid UUID v4 shape, and the index can be read
// back from the last block in SQL, which is how verdict.sql joins a stored row to its expected row.
const eventId = (i) => `${RUN_ID}-0000-4000-8000-${i.toString(16).padStart(12, "0")}`;

export default function () {
  const p = exec.scenario.iterationInTest;   // arrival slot 0, 1, 2, ... (each slot is used once per pass)
  if (p >= SEND_ORDER.length) return;        // RATE x DURATION is a bit more than needed; the extra slots send nothing
  const i = SEND_ORDER[p];
  const c = lateClass(i);
  const body = JSON.stringify({
    event_id: eventId(i),
    type: "c2.reading",
    occurred_at: new Date(BASE_MS + offsetMs(i)).toISOString(),
    schema_version: 1,
    payload: { n: i, key: i % KEYS, v: (i * 7919) % 10007 },
  });
  const res = http.post(`${__ENV.BASE_URL || "http://localhost:8000"}/v1/events`, body, {
    headers: { "content-type": "application/json", authorization: `Bearer ${API_KEY}` },
    timeout: "15s",
  });
  sent.add(1, { late_class: c < 0 ? "on_time" : LATE_NAME[c] });
  if (res.status === 202) respOk.add(1);
  else if (res.status === 503) respFail.add(1);
  else respOther.add(1);
}
