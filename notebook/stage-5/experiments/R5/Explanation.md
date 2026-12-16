# R5 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

One tenant's limit is one Redis key, so its checks cannot be spread over more Redis capacity. Stage 5 built a lease
mode (ADR 0015) to cut those calls, but its default stayed `direct`, and its costs were only bounded on paper. R5
measures three things:
- the Redis ceiling for one key;
- how many calls leasing actually removes, both for the limiter and for Redis as a whole;
- what it costs in accuracy, including when a node dies holding tokens.

The answer tells me whether `direct` is the right default, and which lease size I would pick if a tenant ever came
near the ceiling.

## Hypothesis

- One tenant's bucket is a single hot key, so its decisions per second are capped by the Redis op rate (one thread).
  On one Redis instance a hot key is no slower than spread keys; the cap is the instance's.
- Leasing blocks of N tokens cuts the limiter's Redis calls by about N, and by more for a tenant over its limit,
  because denials are decided locally too.
- Accuracy pays for it: tokens held on nodes at the end, the bucket waiting for a whole block, and tokens on a node
  that dies are all lost. So a lease limiter under-admits by a few blocks over a run.

## Predictions (written before the run)

Notation: limit r = 1000/s, burst b = 1000, run T = 40 s, ideal = b + r × T = 41 000 admitted; offered 2400/s over 2
nodes (1200/s each); L = LEASE_SIZE.

1. **Part A ceiling.** `token-hot`, pipeline 1: **60 000-100 000 calls/s**; pipeline 16: **150 000-300 000 calls/s**.
   `token-spread` is within ±15 % of `token-hot` (one thread, the key does not matter). `lease100-hot` runs at the
   same calls/s (±15 %) but moves 100 tokens per call, so **≥ 5 000 000 tokens/s** per tenant.
   Direct, a tenant's ceiling = the instance's calls/s, shared with every other tenant.
2. **Limiter calls/s (part B):**

   | Variant | Calls/s |
   | --- | --- |
   | direct | ≈ **2 400** (every request, denials included) |
   | lease10 | ≈ **100** |
   | lease100 | ≈ **10** |
   | lease500 | ≈ **2-4** |

   The lease values are r / L plus a few partial calls, ±30 %. So the cut is ≈ 24× / 240× / 1 000×, more than L,
   because the 1 400/s denials cost no call.
3. **All Redis commands/s (redis_exporter):**
   - Idempotency makes 2 calls per admitted request (begin, complete) = 2 000/s in every variant.
   - Direct ≈ 2 400 + 2 000 = **4 400/s** plus background.
   - Any lease ≈ **2 000-2 100/s**.

   So Redis as a whole sees only a **≈ 2×** cut. If Redis counts the commands inside the scripts as well, both
   numbers are about 3× higher, but the ratio stays about 2×.
4. **Accuracy (part B), acc_err = admitted − 41 000:**

   | Variant | Mean over 3 repeats |
   | --- | --- |
   | direct | **within ±0.3 %** (±120) |
   | lease10 | ≈ **−15** |
   | lease100 | ≈ **−150** (−0.4 %) |
   | lease500 | ≈ **−750** (−1.8 %) |

   For the lease variants the bound is [−3L, 0]: up to L on each node plus up to L waiting in the bucket at the
   end, about half of each on average. Never above +0.3 %: every token comes out of the bucket.
5. **Expired tokens ≈ 0** in every lease run. A node spends a block of 500 in 500 / 1 200 ≈ 0.4 s, which is less
   than the TTL of 1 s.
6. **Part C (node death at 20 s):**
   - direct: acc_err the same as part B direct (no state on the node). At most about 10 tokens are lost to requests
     in flight at the kill.
   - lease500: acc_err ≈ part B lease500 **− 250** (the tokens :8002 held at the kill: 0-500, about half on average).
   - `rerouted` ≈ 1 200/s × 20 s ≈ **24 000**. Admitted per second goes back to 1 000/s within about 1 s of the kill.
7. **Latency:** p50 of the 429s falls by about 0.2-0.5 ms with leasing (one round trip fewer). For the 202s, p50
   does not change (Kafka dominates).
8. **What I expect NOT to change:** admitted per second (1 000/s after the first second), dropped iterations (0),
   limiter fallbacks (0).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | 2 ingest-api nodes, :8001 on cpus 0,6 and :8002 on cpus 4,10, `REDIS_MODE=standalone` (ep-redis :6379), token bucket, policy local, `LIMITER_EXPECTED_NODES=2`; restarted per run |
| Variants          | `LIMITER_MODE=direct`; `LIMITER_MODE=lease` with `LEASE_SIZE` 10 / 100 / 500, `LEASE_TTL_MS=1000` |
| Probe (part A)    | `redis-benchmark` inside ep-redis, db 15, 300 000 `EVALSHA` calls, 50 clients, pipeline 1 and 16: token_bucket on 1 key and on 100 000 random keys, lease (want 100) on 1 key |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, tenant r5_t (limit 1000/s, burst 1000), k6 `constant-arrival-rate` 2 400/s round-robin over both nodes, pinned to cpus 1,2,3,7,8,9 |
| Fault (part C)    | SIGKILL of :8002 at 20 s; a refused request is re-sent once to :8001 |
| Matrix            | A: 3 configs × 2 pipelines × 3 repeats; B: 4 variants × 3 repeats; C: 2 variants × 3 repeats; 40 s runs; about 21 min |
| Dashboard         | [R5 - Token leasing](../../../../infra/observability/dashboards/stage-5/R5%20-%20Token%20leasing.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: :8001 and :8002 are free, ep-redis is the primary, redis-benchmark is present, and admin-api and
   Prometheus are up.
2. Part A: load the scripts into db 15, then run each config and pipeline depth, rotated per repeat. Write
   `probe.tsv` and delete the keys.
3. Parts B and C, per repeat (variants rotated):
   - start both nodes, then wait 5 s so the bucket is full;
   - run k6 for 40 s (part C: kill :8002 at 20 s);
   - write one `summary.tsv` row (admitted vs ideal, limiter calls/s, Redis commands/s, lease counters);
   - stop the nodes.
4. Headline: the per-variant median and range of 3 repeats of `limiter_calls_s`, `redis_cmds_s` and `acc_err`; part C
   minus part B for the same variant; the probe calls/s per config.
5. Discard criteria, decided now:
   - dropped iterations > 0;
   - `resp_other` > 0.1 % of requests;
   - limiter fallbacks > 0;
   - in part B, any re-sent request;
   - in part C, admitted/s on :8001 not back to the limit within 2 s of the kill.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
