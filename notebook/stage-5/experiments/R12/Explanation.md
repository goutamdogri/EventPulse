# R12 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The limiter scripts read Redis `TIME`, so a node with a wrong clock cannot affect a tenant's limit. Is that design
choice worth it? What would go wrong if each node passed its own time instead, and in what form: more admitted in
total, or unfairness between nodes? R12 compares the production clock with an experiment-only "app clock" variant, at
skews of 0, 200 and 1000 ms on one of two nodes, for three algorithms. The result tells me how much Redis `TIME`
protects, and that a node's NTP state does not need to be part of the limiter's correctness.

## Hypothesis

Limiters that read each node's clock disagree under skew. Using Redis `TIME` in the script removes the problem.

## Predictions (written before the run)

The numbers below come from replaying the same schedule (500/s to each node, strictly alternating, 30 s, limit 200/s,
burst 200, B ahead by the skew) through the in-memory twin of the scripts. The twin uses the same integer math and is
checked against the Lua by the oracle test. Admitted per second, A / B (total):

| Algorithm | redis-0 / redis-1000 / app-0 | app-200 | app-1000 |
| --- | --- | --- | --- |
| token | 103 / 103 (207) | **4 / 203** (207) | **4 / 203** (207) |
| fixed | 100 / 100 (200) | **52 / 152** (203) | **7 / 200** (207) |
| sliding-log | 100 / 100 (200) | **3 / 200** (203) | **7 / 200** (207) |

1. **Redis clock**: `share_b` ≈ 0.5 (0.45-0.55) at skew 0 and 1000 for every algorithm. Skew has no effect.
2. **App clock, skew 0**: the same as redis. One clock source, so no disagreement; the test variant changes nothing
   else.
3. **App clock with skew**: the node that is ahead takes almost the whole budget. `share_b` is about **0.98** for
   token, **0.75** for fixed at 200 ms, and **0.97-0.99** otherwise.
   - token: A gets almost nothing. The bucket's timestamp is B's (in A's future), and A's calls are clamped to "no
     refill".
   - fixed at 200 ms: B alone in each new window for 200 ms takes 500 × 0.2 = 100 of its 200. The remaining 100 is
     shared, so A ≈ 50, B ≈ 150.
4. **Total admitted** (`acc_err_pct`): within about **±3 %** of the ideal in every variant. At skews below one window
   the budget moves between nodes; no extra budget is created. The token bucket's ideal (200 + 200 × 30) already
   includes the starting burst. The window algorithms read about 3 % over their 200 × 30 ideal, from the first
   partial window and the boundary.
5. **What I expect NOT to change**: fallbacks 0, only 202 / 429 responses, script round trip the same for both clocks
   (the test variant skips `TIME`, a microsecond-level difference).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Nodes             | 2 × ingest-api: A :8001 (cpus 0,6, true clock), B :8002 (cpus 4,10, skewed); LIMITER_MODE=direct, LIMITER_FAILURE_POLICY=local, REDIS_MODE=standalone (ep-redis) |
| Clock             | redis: Redis TIME in the script (production); app: LIMITER_CLOCK=app, each node's Date.now() (+ LIMITER_CLOCK_SKEW_MS on B) through the scripts' test variant |
| Tenant            | r12_t, 200/s, burst 200 (window algorithms: 200 per 1 s window) |
| Sysctls           | none changed |
| Generator         | k6 on cpus 1,2,3,7,8,9; constant-arrival-rate 1000/s, strictly alternating A / B; 30 s per run |
| Matrix            | 3 algorithms (token, fixed, sliding-log) × 5 variants (redis-0, redis-1000, app-0, app-200, app-1000) × 3 repeats = 45 runs; about 35 min |
| Dashboard         | [R12 - Clock skew](../../../../infra/observability/dashboards/stage-5/R12%20-%20Clock%20skew.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Seed `r12_t` (limit, API key). Per run:
   1. Start both nodes with the algorithm, the clock and B's skew.
   2. Delete the tenant's limiter keys and wait 3 s.
   3. Run k6 for 30 s and record per-node admitted and offered counts.
   4. Read fallbacks and B's clock gauge from Prometheus over the run window.
   5. Stop the nodes.
2. The variant order rotates per repeat; algorithms run in turn within each repeat.
3. Headline: per algorithm × variant, the mean over repeats of `ok_a_s`, `ok_b_s`, `share_b` and `acc_err_pct`.
4. Discard criteria, decided now:
   - fallbacks > 0;
   - responses other than 202 / 429 above 0.1 %;
   - B's clock gauge not matching the variant;
   - a pinned node cpu above 90 % busy.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
