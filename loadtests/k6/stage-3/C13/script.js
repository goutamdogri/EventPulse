// C13: Client clock skew
// ONE k6 script for both variants. Both send THE SAME dataset: N events, of which 12 % carry an occurred_at from a
// broken client clock (years in the past, seconds to years in the future). Only the API's skew bounds change between
// the variants (run.sh restarts the API with other OCCURRED_AT_MAX_* values), so any difference in what is stored, and
// in what the time-based queries answer, comes from the bounds.
//
// The dataset (event i = 0 .. N-1). The class rule is written again in sql/classes.sql, so Postgres can split the
// stored rows by class:
//   class      c = i % 100. c 0..11 = one of the 12 skew classes below (N/100 events each), c >= 12 = on time (88 %)
//   on time    occurred_at = the send moment - (i % 2000) ms   (a normal client: 0 to 2 s old when it arrives)
//   relative   occurred_at = the send moment + offset          (a clock that is off by a fixed amount)
//   absolute   occurred_at = a fixed instant                    (a clock that was reset: 1970, 2000, or a typo year 2099)
// "The send moment" is Date.now() in k6 right before the request. k6 and the API run on the same machine, so the two
// clocks agree to well under a second. That is why the classes near a bound keep a 10 s margin (290 s, 310 s) and
// 1 day margin (364 d, 366 d): the exact edges (300 s, 365 d) are tested by the unit tests, not here.
//
//   payload    { n: i, class: <name>, sent: <the occurred_at string sent> }. "sent" lets sql/classes.sql check that the
//              stored occurred_at is exactly the value the client sent (no shift, no rounding, no clamping).
//
//   BOUNDED    1 = the API runs with the default bounds (300 s / 365 d); 0 = bounds off. Only used to know which
//              status code to EXPECT per class (counter c13_unexpected); it does not change what is sent.
//   RUN_ID     8 hex chars, the first block of every event_id. One variant of one repeat = one RUN_ID
//   VARIANT    bounded | unbounded (tag only, so Grafana can split the variants)
//   N_EVENTS, RATE, DURATION, API_KEY, PHASE as in the other stage-3 scripts
//
// Response-class counters (resp_202 / resp_503 / resp_other) are read by loadtests/k6/analyze.py (--ok-code 202).
// A 422 from the bounds lands in resp_other: in the bounded variant 8 % of the requests are 422 ON PURPOSE.
import http from "k6/http";
import exec from "k6/execution";
import { Counter } from "k6/metrics";

const N = Number(__ENV.N_EVENTS || 60000);
const RUN_ID = (__ENV.RUN_ID || "").toLowerCase();
const API_KEY = __ENV.API_KEY || "";
const BOUNDED = (__ENV.BOUNDED || "1") === "1";
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error("RUN_ID must be 8 hex characters");
if (!API_KEY) throw new Error("API_KEY is required");
if (N % 100 !== 0) throw new Error("N_EVENTS must be a multiple of 100");

const DAY = 86400000;
// The 12 skew classes, in the order of c = i % 100. `expect` = the status under the default bounds, and the reason.
//   ms: offset from the send moment (relative), or at: a fixed ISO instant (absolute)
const CLASSES = [
  { name: "epoch0", at: "1970-01-01T00:00:00.000Z", expect: "too_old" },   // clock never set: Unix time 0
  { name: "y2000", at: "2000-01-01T00:00:00.000Z", expect: "too_old" },    // RTC reset to a default date
  { name: "past_2y", ms: -730 * DAY, expect: "too_old" },
  { name: "past_366d", ms: -366 * DAY, expect: "too_old" },                // 1 day outside the 365-day bound
  { name: "past_364d", ms: -364 * DAY, expect: "ok" },                     // 1 day inside it
  { name: "past_1d", ms: -1 * DAY, expect: "ok" },
  { name: "fut_30s", ms: 30000, expect: "ok" },                            // a clock a little fast: accepted, counted as "ahead"
  { name: "fut_290s", ms: 290000, expect: "ok" },                          // 10 s inside the 300 s bound
  { name: "fut_310s", ms: 310000, expect: "future" },                      // 10 s outside it
  { name: "fut_1d", ms: 1 * DAY, expect: "future" },                       // wrong day (time zone bug of +24 h)
  { name: "fut_1y", ms: 365 * DAY, expect: "future" },                     // wrong year
  { name: "y2099", at: "2099-01-01T00:00:00.000Z", expect: "future" },     // a typo year
];
const SKEW = CLASSES.length;   // 12
const REASON = { too_old: "occurred_at_too_old", future: "occurred_at_in_future" };

const respOk = new Counter("resp_202");
const respFail = new Counter("resp_503");
const respOther = new Counter("resp_other");   // 4xx (the 422 of the bounds), other 5xx, timeouts
const sent = new Counter("c13_sent");           // events really sent, tagged skew_class
// A response that is not what the policy says it should be: wrong status, or a 422 with the wrong reason. Must stay 0
// in both variants. It is the API-side half of the verdict (the stored side is in sql/classes.sql).
const unexpected = new Counter("c13_unexpected");

export const options = {
  // Bodies are kept only where they are read (the 422 reason), see responseType below.
  discardResponseBodies: true,
  tags: { variant: __ENV.VARIANT || (BOUNDED ? "bounded" : "unbounded"), phase: __ENV.PHASE || "measured" },
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 1000),
      timeUnit: "1s",
      duration: __ENV.DURATION || "62s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 100),
      maxVUs: Number(__ENV.MAX_VUS || 1000),   // dropped_iterations > 0 = some events were never sent: the run is invalid
    },
  },
};

// event_id of event i: <RUN_ID>-0000-4000-8000-<i as 12 hex digits>. The index can be read back in SQL.
const eventId = (i) => `${RUN_ID}-0000-4000-8000-${i.toString(16).padStart(12, "0")}`;

export default function () {
  const i = exec.scenario.iterationInTest;   // arrival slot = event index; the classes are interleaved (i % 100)
  if (i >= N) return;                        // RATE x DURATION is a bit more than needed; the extra slots send nothing
  const c = i % 100;
  const cls = c < SKEW ? CLASSES[c] : null;
  const now = Date.now();
  let occurredAt;
  if (!cls) occurredAt = new Date(now - (i % 2000)).toISOString();
  else if (cls.at) occurredAt = cls.at;
  else occurredAt = new Date(now + cls.ms).toISOString();
  const name = cls ? cls.name : "on_time";

  const body = JSON.stringify({
    event_id: eventId(i),
    type: "c13.reading",
    occurred_at: occurredAt,
    schema_version: 1,
    payload: { n: i, class: name, sent: occurredAt },
  });
  const res = http.post(`${__ENV.BASE_URL || "http://localhost:8000"}/v1/events`, body, {
    headers: { "content-type": "application/json", authorization: `Bearer ${API_KEY}` },
    timeout: "15s",
    responseType: cls ? "text" : "none",   // read the body of the skewed 12 % only (the 422 reason); on-time bodies are dropped
  });
  sent.add(1, { skew_class: name });
  if (res.status === 202) respOk.add(1);
  else if (res.status === 503) respFail.add(1);
  else respOther.add(1);

  // What the policy says should happen to this event.
  const expect = !cls || !BOUNDED ? "ok" : cls.expect;
  let ok;
  if (expect === "ok") ok = res.status === 202;
  else ok = res.status === 422 && typeof res.body === "string" && res.body.indexOf(REASON[expect]) >= 0;
  if (!ok) unexpected.add(1, { skew_class: name, code: String(res.status) });
}
