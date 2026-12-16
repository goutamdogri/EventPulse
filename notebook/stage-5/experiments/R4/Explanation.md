# R4 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 5 put Redis on the hot path of every ingest request, and ADR 0016 gave the limiter a 5 ms budget and a breaker
without measuring what that budget buys. R4 asks how a *slow* Redis (not a dead one) changes ingest latency, errors
and requests in flight, with today's budgets and with no useful timeout at all. The answer tells me whether the
budgets (limiter 5 ms, idempotency 50 ms) are set sensibly. It also tells me what a missing timeout would cost, in
numbers I can use for every hot-path dependency later (Little's Law turned into memory and slots).

## Hypothesis

- Every ingest request waits for Redis three times in a row (limiter, idempotency begin, idempotency complete), so
  added Redis latency L shows up in ingest latency as about 3 x L. It is one-for-one per round trip, not hidden or
  averaged away.
- With tight budgets, the added latency is capped. Once a budget is exceeded, the breakers open, and requests return
  to normal speed through the fallbacks. The cost is approximate limiting and no duplicate check.
- With no timeout, latency follows L without limit, the requests in flight grow as λ x W, and a Redis that never
  answers turns into a full ingest outage. Requests pile up until the node guard sheds everything new.

## Predictions (written before the run)

Notation: λ = 200 req/s; W0 = the 0 ms cell's mean latency (I expect about 10-20 ms, mostly Kafka `acks=all`);
L = the added delay per Redis reply.

1. **none, latency (p50 vs the 0 ms cell): +3 x L.** +15 ms at 5, +60 ms at 20, +300 ms at 100, +1 500 ms at 500 ms
   (±20 %).
2. **none, in flight (Little): N = λ x (W0 + 3L)**:
   - 0 ms: about 2-4
   - 5 ms: ≈ 6
   - 20 ms: ≈ 15
   - 100 ms: ≈ 63
   - 500 ms: ≈ **303**

   The node gauge (`inflight_avg`) matches `littles_n` within about 15 % in every non-blackhole cell.
3. **none, blackhole: a full outage.**
   - 202s stop at the toxic.
   - k6's requests time out after 10 s (≈ 100 % `other` from second 10 on).
   - The node's in-flight count climbs at ≈ 200/s and reaches the node guard (4096) after ≈ **20 s**. From then on,
     every new request gets 503 at once.
   - k6 VUs level off near 200 x 10 s = 2 000.
   - So roughly the first 10 s show 0 % success and growing waits, then timeouts, then 503s.
4. **tight, 5 ms:** the limiter's round trip (5 + ~0.3 ms) is just over its 5 ms budget. Every limiter call times out,
   the breaker opens after 5 failures, and the limiter then decides locally (one probe per second). The idempotency
   calls (2 x 5 ms) stay inside their 50 ms budget. So p50 ≈ W0 + **10 ms**, and `limiter_fallbacks` ≈ one per
   request (≈ 8 000 per cell).
5. **tight, 20 ms:** p50 ≈ W0 + **40 ms**. Idempotency still fits (20 < 50) and pays twice, while the limiter is in
   local fallback. This is the slowest tight cell.
6. **tight, 100 and 500 ms and blackhole:** the idempotency calls exceed 50 ms. Its breaker opens after 5 failures,
   and the requests fail open. p50 returns to ≈ **W0**, faster than the 20 ms cell. p99 stays near the 0 ms cell's
   p99, because the probes (one per cooldown of 2 s, out of 400 requests in that time) are 0.25 % of requests, below
   the 1 % that p99 looks at. `idem_fail_open` ≈ every request (≈ 8 000 per cell). 0 errors.
7. **So tight is non-monotonic:** 0 < 5 < 20 > 100 ≈ 500 ≈ blackhole in p50. The worst Redis for latency is a slow one
   just under the budget.
8. **CPU:** API CPU stays the same within ±20 % across all levels of both variants (waiting costs no CPU). Memory
   grows in none + blackhole with the thousands of hung requests.
9. **What I expect NOT to change:** the accepted rate stays 200/s in every cell except none + blackhole; no 503 except
   none + blackhole; event-loop lag stays low everywhere.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | a fresh ingest-api per variant on :8001, `REDIS_MODE=standalone`, `REDIS_URL=redis://localhost:16379` (Toxiproxy "redis" -> ep-redis), `LIMITER_FAILURE_POLICY=local`, `LIMITER_EXPECTED_NODES=1`, token bucket direct; node guard 4096; pinned to cpus 0,6 |
| Variants          | tight: limiter 5 ms + breaker (5 failures, probe 1 s), idempotency command timeout 50 ms + breaker (5 failures, cooldown 2 s); none: both 60 000 ms, breakers off |
| Fault             | Toxiproxy toxic on Redis -> node: latency 0 / 5 / 20 / 100 / 500 ms (jitter 0), and a blackhole (timeout toxic, timeout 0) |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, one tenant (limit 1000/s, max_inflight 10000), k6 `constant-arrival-rate` 200/s, request timeout 10 s, up to 3 000 VUs, pinned to cpus 1,2,3,7,8,9 |
| Matrix            | 2 variants x 6 levels x 3 repeats = 36 cells of 40 s (latency levels rotated, blackhole last); about 30 min |
| Dashboard         | [R4 - Redis latency](../../../../infra/observability/dashboards/stage-5/R4%20-%20Redis%20latency.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: the Toxiproxy proxy exists, ep-redis is the primary, admin-api and Prometheus are up. Seed the tenant.
2. For each repeat and variant: start a fresh node. For each level: set the toxic, wait 3 s, run k6 for 40 s, remove
   the toxic, then write one `summary.tsv` row (the analyzer's latency and error columns, plus Little's number,
   in-flight, fallbacks, fail_open and shedding from Prometheus over the cell). Stop the node after the blackhole.
3. Headline: per variant and level, the median and range of 3 repeats of p50 and p99 minus the 0 ms cell of the same
   repeat (the added latency), and `inflight_avg` next to `littles_n`.
4. Discard criteria, decided now:
   - dropped iterations > 0 in any cell except none + blackhole;
   - event-loop lag p99 above 20 ms in a 0 ms cell (the node, not Redis, was slow);
   - a toxic still active at the start of a 0 ms cell (checked through the Toxiproxy API);
   - ep-redis not the primary.

   A discarded cell is re-run, not dropped silently.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
