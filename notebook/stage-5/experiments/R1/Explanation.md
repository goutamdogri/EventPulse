# R1 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 5 picked the token bucket for ingest limits (ADR 0014) from one benchmark run per pattern. R1 asks the question
again, more carefully: under identical bursty traffic, how close does each of the four algorithms get to the limit,
and what does each cost in Redis commands, CPU, memory per tenant and added request latency? With the answer I can
defend (or change) the algorithm choice with numbers that have repeats, and I can say exactly which burst shape
breaks which algorithm. This includes the real ingest request path, not only the limiter in isolation.

## Hypothesis

- **Fixed window** lets through about 2 x its limit when traffic straddles a window edge. Each window has a full
  allowance, and nothing connects one window to the next.
- **Sliding window counter** stays close to the exact limit at the cost of a fixed window. Its error comes from
  assuming the previous window's traffic was spread evenly, so it over-admits when that traffic was not.
- **Token bucket** allows a controlled burst (`burst + rate x T`), and it does the same wherever the window edges
  are, because it has none.
- **Sliding log** is exact (never more than `limit` in any 1 s), but its memory per tenant grows with the limit.
- In the real request path, the four cost about the same latency, because the Redis round trip dominates and the
  script work is microseconds.

## Predictions (written before the run)

Notation: limit L = 50/s, burst B = 50. Square wave: 1 s on at 4 x L = 200 requests/s per tenant, 1 s off (mean
2 x L). "Per burst" = admitted by one tenant in one on-second.

1. **Aligned bursts (bench `bursty-aligned`), per burst:** fixed **50**, sliding **50**, sliding log **50**,
   token **≈ 100**. Token: 50 tokens in the full bucket + 50 refilled during the 1 s burst = 100; the off second
   refills 50 again. The windows see one burst each and nothing in the window before. This matches step 3b (token
   49 500 vs 25 000 admitted, max in 1 s 99 vs 50-51).
2. **Straddling bursts (bench `bursty-straddle` and part B), per burst:**
   - fixed **≈ 100**: 50 in the window holding the first half and 50 in the next window. Max in any 1 s = 100 = 2 x L.
   - token **≈ 100**: the same as aligned, since the edges do not matter to it.
   - sliding log **50**: the 50 it admits in the first 250 ms expire only after the burst has ended.
   - sliding counter **≈ 75**. The maths: the second half of a burst lands at the start of window N+1, where the
     previous window N holds the first half's 50. At 500 ms into window N+1 the estimate is 50 x 0.5 + cur ≤ 50,
     so cur ≤ 25. In the next burst, the first half sits in a window whose previous window holds only those 25, and
     that weight fades to 0 by the end of the window, so it admits up to the full 50. 50 + 25 = 75, i.e. 1.5 x L in
     one second.
   - Mean admitted rate per tenant: fixed and token 100 / 2 s = **50/s** (= L), sliding **37.5/s**, sliding log
     **25/s**.
3. **Boundary pattern (bench `boundary`), max in any 1 s:** fixed **100** (2 x L in 2 ms), token **≈ 99** (50 at
   one edge, then 50 again 998 ms later after the refill), sliding **≈ 50**, sliding log **50-64** (step 3b measured
   64; my guess is that the bench's clock and Redis TIME disagree by a millisecond at the edge).
4. **Redis commands per request (bench, inside scripts counted).** The fixed path is `evalsha + time + get` = 3, plus
   `incrby` per admitted request. The sliding path is `evalsha + time + mget` = 3, plus `incrby + pexpire` per
   admitted request. Token is always 5 (`evalsha time hmget hset pexpire`).
   - aligned (admitted share 50/200 = 25 %): fixed **3.25**, sliding **3.5**, token **5.0**, sliding log **≈ 6.8**
     (step 3b numbers, the same shares).
   - straddle: fixed 3 + 0.5 = **3.5**, sliding 3 + 2 x 0.375 = **3.75**, token **5.0**, sliding log **≈ 6.8**
     (its admitted share stays 25 %).
   - The 3 repeats agree within ±0.05: the commands are determined by the decisions, and the decisions by the
     arrivals.
5. **Redis CPU per 1000 requests** follows the commands. Fixed and sliding are about 25-30 % cheaper than token and
   sliding log, as in step 3b (13.8 / 15.8 vs 19.5 / 19.7 ms). I expect the same ranking in every repeat, with a
   ±15 % spread between repeats (Redis CPU counters are coarse).
6. **Memory per tenant (`mem-*`, steady at 1.5 x the limit).**
   - fixed, sliding, token: **≈ 100-190 B** at every limit (one hash or one to two counters).
   - sliding log: about the limit's worth of entries.
     - limit 10: ≈ 10 x 35 B + overhead ≈ **0.4 KB**.
     - limit 100: listpack (100 < 128) ≈ 100 x 35 B ≈ **3.5 KB**.
     - limit 1000: converted to skiplist + hash, ≈ 1000 x 80-120 B ≈ **80-120 KB**.
   - So between limit 100 and 1000 the log's memory grows about 25-30x for a 10x limit, because of the format
     switch.
7. **Bench call latency.** p50 **0.3-0.5 ms** for all four at limit 50 (step 3b: 0.32-0.44 ms), and no algorithm
   more than 0.1 ms from the others at p50. The exception I expect is sliding log at limit 1000: there,
   `ZREMRANGEBYSCORE` removes about 1.5 entries per call from a 1000-entry skiplist, which is still O(log N), so at
   most +0.1 ms.
8. **Part B, through ingest (`admitted_per_burst` column):** fixed **≈ 100**, token **≈ 100**, sliding **≈ 75**,
   sliding log **≈ 50**, off **200** (everything). The warm-up request per tenant is refilled during the gap, so it
   does not change this.
9. **Part B, added latency:** `check_p50_ms` of every algorithm is **0.2-0.5 ms above off** (one Redis round trip on
   the local Docker network). The four algorithms are within **0.1 ms** of each other at p50. At p99 I expect them to
   overlap across repeats, so I would not claim a ranking from p99.
10. **What I expect NOT to change:** the number of limiter round trips per request (exactly 1 for all four, from
    `ep_ratelimit_redis_calls_total`), and the decisions' source (100 % `redis`, no fallbacks).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | Part B: R1's own ingest-api, `node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js` on :8001, `LIMITER_ALGORITHM=<variant>` (off = `RATE_LIMIT_ENABLED=false`), `LIMITER_MODE=direct`, pinned to cpus 0,6. Restarted for every run. |
| Limiter state     | Redis ep-main (standalone, `noeviction`), keys `rl:fw|sw|tb|sl:{tenant}`; time from Redis `TIME`. Bench: database 15, keys deleted after every call |
| Tenants           | Part B: `r1_t0..r1_t9`, `rate_per_s = burst = 50`, seeded through the admin API. Bench: 100 synthetic tenants (2 or 20 in the memory sweep) |
| Sysctls           | none changed |
| Route / generator | Part A: `tools/limiter-bench` (Node, 64 concurrent callers, not pinned), with the new `--offset-ms` option. Part B: k6 `constant-arrival-rate` at 2000 iterations/s, sending only in the on half of each 2 s cycle (offset 500 ms after the even second), through `loadtests/k6/runner.sh`, pinned to cpus 1,2,3,7,8,9 |
| Matrix            | A: 3 repeats x [bursty-aligned, bursty-straddle, boundary (20 s each), mem-10/100/1000 (10 s each)] x 4 algorithms, order rotated per repeat: about 20 min. B: 3 repeats x 5 variants x 60 s, rotated: about 21 min. Total about 41 min. No probe runs (nothing heavy is attached) |
| Dashboard         | [R1 - Limiter algorithms](../../../../infra/observability/dashboards/stage-5/R1%20-%20Limiter%20algorithms.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: Redis reachable for the bench. For part B: admin-api up, ingest-api built, nothing on :8001, Prometheus
   ready.
2. Part A: for each repeat, one bench call per config. Every call runs the four algorithms in turn on the same
   arrivals (seed = repeat number), and the order rotates by one each repeat. Each call's JSON becomes rows in
   `bench.tsv`. Accuracy (admitted, ideal, max in 1 s), commands, CPU and memory are read from these rows only.
3. Part B: seed the tenants. Then for each repeat and each variant (rotated): start the ingest node with that
   variant, send one warm-up request per tenant, rest 10 s, run k6 for 60 s (30 bursts), stop the node. Each run
   gives one row in `summary.tsv`, with `admitted_per_burst` from k6 and the latency, Redis and CPU columns from
   Prometheus over that run's window.
4. Headline numbers are the **median of 3 repeats** with their range. A one-repeat result is never quoted.
5. Discard criteria, decided now:
   - Part B: `k6 dropped_iterations > 0`; responses that are neither 202 nor 429 above 0.1 % of requests; any
     `ep_ratelimit_fallback_total` increase in the window; event-loop lag p99 above 20 ms; k6 cpus busy above 70 %.
   - Part A: bench schedule lag p99 above 50 ms (the burst shape is smeared, so the accuracy numbers describe
     another pattern); a failed bench call.
   - Any Redis failover during the run (the bucket state may be reset).
   - A discarded run is re-run, not dropped silently.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
