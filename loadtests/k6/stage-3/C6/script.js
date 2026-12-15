// C6: Key reuse with different payload
// ONE k6 script for both variants (IDEM=on | off). Every iteration is one PAIR of requests with the same
// idempotency key: first request A, then request B. The CASE of the pair decides how B differs from A.
//
// Two kinds of cases (the "group" tag), named after what docs/api-contract.md says about them:
//   equal       B is the SAME event as A under the contract, only written differently (key order, whitespace,
//               number form, Unicode form, time zone, ...). The contract says: 202 with Idempotent-Replayed: true,
//               nothing produced
//   different   B is a DIFFERENT event that reuses A's key. The contract says: 422 idempotency_key_reused,
//               nothing produced
// The cases (B compared to A):
//   same        byte-for-byte the same body (the control)
//   keyorder    the keys of every object written in reverse order (top level, payload, payload.meta)
//   whitespace  pretty-printed: newlines and two-space indentation
//   numform     10 written as 10.0, 1 written as 1e0
//   escape      "café" written with a JSON escape: "café"
//   unicode     "café" in NFD (e + combining accent U+0301) instead of NFC (one code point é)
//   tzoffset    occurred_at as the same instant in +05:30 instead of Z
//   submilli    occurred_at with 3 more fractional digits (.123 -> .123999); the contract truncates to ms
//   idcase      event_id in upper case (UUIDs are case-insensitive; no Idempotency-Key header, so the key IS the id)
//   extra       an unknown top-level field ("client_note"), not part of the event
//   payload     payload.qty 10 -> 11
//   arrayorder  payload.tags ["a","b"] -> ["b","a"] (array order is data, unlike key order)
//   strnum      payload.qty 10 -> "10" (string instead of number)
//   nullfield   payload gets "note": null (a null field is not the same as a missing field)
//   bignum      payload.big 9007199254740992 -> 9007199254740993 (2^53 and 2^53 + 1: different numbers, but a
//               JavaScript number cannot hold 2^53 + 1)
//   headerkey   both requests carry the same Idempotency-Key HEADER, but B has another event_id
//   race        like "payload" (qty 10 vs 11), but A and B are sent at the same moment (http.batch), not one after
//               the other, so B can arrive while A's key is still "inflight"
//
// Every pair's event_id: <RUN_ID>-<case number, 4 hex>-4000-<8000 for A | 8001 for B in headerkey>-<pair i, 12 hex>,
// a valid UUID v4 shape. run.sh groups Kafka keys and Postgres rows by the case block, so one pass measures every case.
//
// Env:
//   RATE        pairs per second (open model, constant-arrival-rate). One pair = 2 requests
//   DURATION    e.g. 60s
//   CASES       comma-separated subset of the cases (default: all, in the order of ALL_CASES)
//   IDEM        on | off: only a tag here. run.sh starts the API with IDEM_ENABLED=true or false
//   RUN_ID      8 hex chars, unique per pass
//   BASE_MS     epoch ms; pair i has occurred_at = BASE_MS + i ms (inside the API's clock-skew bounds)
//   API_KEY     bearer key of the one tenant
//   PHASE       measured | probe
//
// Response-class counters (resp_202 / resp_422 / resp_other) are read by loadtests/k6/analyze.py
// (--ok-code 202 --fail-code 422). 422 is the RIGHT answer in the "different" cases, so the analyzer's error verdict
// is not a failure here; the per-case outcome counters below are what C6 is about.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";

// name:group, in a fixed order. The position (1-based) is the case number in the event_id. run.sh reads this
// exact line (grep '^const ALL_CASES'), so the two files can never disagree about the numbering.
const ALL_CASES = "same:equal,keyorder:equal,whitespace:equal,numform:equal,escape:equal,unicode:equal,tzoffset:equal,submilli:equal,idcase:equal,extra:equal,payload:different,arrayorder:different,strnum:different,nullfield:different,bignum:different,headerkey:different,race:different";

// What one pair can end as (the "outcome" tag of c6_pairs):
//   replayed         B got 202 with Idempotent-Replayed: true (answered from Redis, nothing produced)
//   accepted_again   B got 202 WITHOUT that header: B was produced as a new event
//   rejected         B got 422
//   in_progress      B got 409 (A's key was still inflight)
//   a_won / b_won    race only: exactly one 202 (not replayed) and one 422, and the 202 went to A / to B
//   both_accepted    race only: both got 202 and neither was replayed (both produced)
//   a_failed         A itself did not get a plain 202 (the pair says nothing about B)
//   other            anything else (a 5xx, a timeout, 400, ...)
const OUTCOMES = ["replayed", "accepted_again", "rejected", "in_progress", "a_won", "b_won", "both_accepted", "a_failed", "other"];

const ALL = ALL_CASES.split(",").map((s, k) => {
  const [name, group] = s.split(":");
  return { name, group, no: (k + 1).toString(16).padStart(4, "0") };
});
const WANTED = (__ENV.CASES || "").split(",").map((s) => s.trim()).filter(Boolean);
const ACTIVE = WANTED.length ? ALL.filter((c) => WANTED.includes(c.name)) : ALL;
if (WANTED.length && ACTIVE.length !== WANTED.length) throw new Error(`unknown case in CASES=${__ENV.CASES}`);

const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const BASE_MS = Number(__ENV.BASE_MS || 0);
const API_KEY = __ENV.API_KEY || "";
const URL = `${__ENV.BASE_URL || "http://localhost:8000"}/v1/events`;
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!(BASE_MS > 0)) throw new Error("BASE_MS must be an epoch in ms");
if (!API_KEY) throw new Error("API_KEY is required");

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_422");
const respOther = new Counter("resp_other");   // 409, 4xx other than 422, 5xx, and status 0 (timeout / connection error)
const pairs = new Counter("c6_pairs");          // one count per pair, tagged case, group and outcome

// One threshold per case x outcome that can never fail (count >= 0). Its only job: k6's summary export then
// contains a sub-metric "c6_pairs{case:X,outcome:Y}" for each, which run.sh reads per case from the lap JSON.
const thresholds = {};
for (const c of ACTIVE) for (const o of OUTCOMES) thresholds[`c6_pairs{case:${c.name},outcome:${o}}`] = ["count>=0"];

export const options = {
  discardResponseBodies: true,   // only status codes and headers are needed
  tags: { idem: __ENV.IDEM || "none", phase: __ENV.PHASE || "measured" },
  thresholds,
  scenarios: {
    pairs: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 170),
      timeUnit: "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 50),
      maxVUs: Number(__ENV.MAX_VUS || 500),   // dropped_iterations > 0 = some pairs were never sent: invalid pass
    },
  },
};

const hex12 = (i) => i.toString(16).padStart(12, "0");
const idOf = (c, i, side) => `${RUN_ID}-${c.no}-4000-${side}-${hex12(i)}`;
const isoAt = (ms) => new Date(ms).toISOString();   // always "YYYY-MM-DDTHH:MM:SS.mmmZ"

// Request A of pair i: the same shape for every case. The payload holds one field for each thing a case changes.
function eventA(c, i) {
  return {
    event_id: idOf(c, i, "8000"),
    type: "c6.key_reuse",
    occurred_at: isoAt(BASE_MS + i),
    schema_version: 1,
    payload: { n: i, qty: 10, name: "café", tags: ["a", "b"], big: 9007199254740992, meta: { a: 1, z: 2 } },
  };
}

// Writes the keys of every object in reverse order. Arrays keep their order (that is the arrayorder case).
const reverseKeys = (v) =>
  Array.isArray(v) ? v
  : v !== null && typeof v === "object" ? Object.fromEntries(Object.keys(v).reverse().map((k) => [k, reverseKeys(v[k])]))
  : v;

// Replaces one exact piece of A's JSON text; throws if it is not there, so a typo can never send B == A silently.
function swap(text, from, to) {
  if (!text.includes(from)) throw new Error(`body has no ${from}`);
  return text.replace(from, to);
}

// Request B of pair i: { body (JSON text), headers }. The text is built by hand where the difference is only in
// how the JSON is written (JSON.stringify would normalise it away).
function requestB(c, i, a, aText) {
  const b = JSON.parse(aText);
  switch (c.name) {
    case "same":       return aText;
    case "keyorder":   return JSON.stringify(reverseKeys(a));
    case "whitespace": return JSON.stringify(a, null, 2) + "\n";
    case "numform":    return swap(swap(aText, '"qty":10,', '"qty":10.0,'), '"meta":{"a":1,', '"meta":{"a":1e0,');
    case "escape":     return swap(aText, '"name":"café"', '"name":"caf\\u00e9"');
    case "unicode":    b.payload.name = "café"; return JSON.stringify(b);
    case "tzoffset": {
      // The same instant written as local time at +05:30: shift the clock by 5 h 30 min, then label it +05:30.
      b.occurred_at = isoAt(BASE_MS + i + 330 * 60 * 1000).replace("Z", "+05:30");
      return JSON.stringify(b);
    }
    case "submilli":   b.occurred_at = a.occurred_at.replace("Z", "999Z"); return JSON.stringify(b);
    case "idcase":     b.event_id = a.event_id.toUpperCase(); return JSON.stringify(b);
    case "extra":      b.client_note = "second attempt"; return JSON.stringify(b);
    case "payload":
    case "race":       b.payload.qty = 11; return JSON.stringify(b);
    case "arrayorder": b.payload.tags = ["b", "a"]; return JSON.stringify(b);
    case "strnum":     b.payload.qty = "10"; return JSON.stringify(b);
    case "nullfield":  b.payload.note = null; return JSON.stringify(b);
    case "bignum":     return swap(aText, '"big":9007199254740992', '"big":9007199254740993');   // a JS number cannot hold ...993, so it is written as text
    case "headerkey":  b.event_id = idOf(c, i, "8001"); return JSON.stringify(b);
  }
  throw new Error(`no body builder for case ${c.name}`);
}

const replayedHdr = (r) => r.headers["Idempotent-Replayed"] === "true";
const plain202 = (r) => r.status === 202 && !replayedHdr(r);

function countResponse(r, tags) {
  if (r.status === 202) respOk.add(1, tags);
  else if (r.status === 422) respFail.add(1, tags);
  else respOther.add(1, tags);
}

function outcomeSequential(ra, rb) {
  if (!plain202(ra)) return "a_failed";
  if (rb.status === 202) return replayedHdr(rb) ? "replayed" : "accepted_again";
  if (rb.status === 422) return "rejected";
  if (rb.status === 409) return "in_progress";
  return "other";
}

function outcomeRace(ra, rb) {
  if (plain202(ra) && plain202(rb)) return "both_accepted";
  if (plain202(ra) && rb.status === 422) return "a_won";
  if (plain202(rb) && ra.status === 422) return "b_won";
  if (ra.status === 409 || rb.status === 409) return "in_progress";
  return "other";
}

export default function () {
  const i = exec.scenario.iterationInTest;
  const c = ACTIVE[i % ACTIVE.length];   // round robin: every case gets the same number of pairs (+-1)
  const a = eventA(c, i);
  const aText = JSON.stringify(a);
  const bText = requestB(c, i, a, aText);
  const headers = { "content-type": "application/json", authorization: `Bearer ${API_KEY}` };
  // headerkey: the key comes from the header, not from the body. A key of [A-Za-z0-9_.:-] only (validated by the API).
  const hdr = c.name === "headerkey" ? { ...headers, "idempotency-key": `c6-${RUN_ID}-${hex12(i)}` } : headers;
  const tagsA = { case: c.name, group: c.group, step: "a" };
  const tagsB = { case: c.name, group: c.group, step: "b" };
  let ra, rb;
  if (c.name === "race") {
    // http.batch sends both at once on two connections; which one reaches Redis first is up to the scheduler.
    [ra, rb] = http.batch([
      ["POST", URL, aText, { headers: hdr, tags: tagsA, timeout: "15s" }],
      ["POST", URL, bText, { headers: hdr, tags: tagsB, timeout: "15s" }],
    ]);
  } else {
    // B only after A's response: A's key is "done" by then (the API marks it done before it answers 202).
    ra = http.post(URL, aText, { headers: hdr, tags: tagsA, timeout: "15s" });
    rb = http.post(URL, bText, { headers: hdr, tags: tagsB, timeout: "15s" });
  }
  countResponse(ra, tagsA);
  countResponse(rb, tagsB);
  const outcome = c.name === "race" ? outcomeRace(ra, rb) : outcomeSequential(ra, rb);
  pairs.add(1, { case: c.name, group: c.group, outcome });
}
