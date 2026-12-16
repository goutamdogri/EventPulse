# R2 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

When one tenant floods the ingest API, how much do the other tenants notice? Does the per-tenant rate limit reduce
that harm to noise, and what does refusing the flood still cost? Step 7 answered this once, with one run per phase,
and its absolute p99 moved from 76 to 234 ms between runs. R2 repeats it with three repeats, measures the consumers
downstream (partition, lag) as well, and adds two tenants that stay within their rate but are still heavy (big
payloads, new event types). With the answer I can state what the request limiter isolates, what it does not, and
which limit Stage 6 still needs.

## Hypothesis

- Without limits, one tenant at 50x its normal rate raises the other tenants' p99. The flood takes most of the node's
  CPU and most of the producer's batches, and every tenant waits for the same batches. It also piles its events onto
  one partition, which can build consumer lag.
- With limits on, the others stay near baseline, because the flood is refused before its body is read. But refusing
  1000 requests/s still costs a visible share of the API's CPU.
- A tenant within its request rate but with large payloads or a new key per request is not stopped by the limiter.
  It moves the bytes to Kafka (payload) or the processor's state (cardinality) instead.

## Predictions (written before the run)

Notation: normal tenants 5 x 40 = 200 req/s; flood 50 x 20 = 1000 req/s; heavy 200 req/s. "Ratio" = the normal
tenants' p99 in the flood window divided by the p99 in the pre window **of the same run** (`flood_p99_ms /
pre_p99_ms`).

1. **baseline:** ratio **0.8-1.2**, i.e. no flood, only noise. This is the noise band against which I judge the other
   variants.
2. **flood-off:**
   - Ratio **1.1-1.5**. Step 7 measured +9 % and +13 % in 60 s and 20 s runs, and +50 % once.
   - 0 429 and 0 5xx for normal tenants. The node is hurt but not broken at 1200 req/s.
   - The flood tenant gets all 60 000 requests (1000/s x 60 s) through.
3. **flood-on:**
   - Ratio within **0.8-1.2**, the same band as baseline. 0 429 for normal tenants.
   - The flood tenant gets about **1220** through (burst 20 + 20/s x 60 s) and about 58 780 429s.
4. **API CPU over the flood window** (step 7: 16 / 60 / 29 %):
   - baseline **≈ 15-20 %**, flood-off **≈ 55-65 %**, flood-on **≈ 25-35 %**.
   - So refusing costs about 13 percentage points: 0.13 core / 980 refusals/s ≈ **0.13 ms CPU per refused request**,
     against roughly (0.60 - 0.16) / 1000 ≈ 0.44 ms per accepted one.
5. **Hot partition (`hot_partition_events`, the most-grown partition in the 60 s):**
   - flood-off **≈ 60 000** (+ 2 400 if a normal tenant hashes to the same partition).
   - flood-on: the flood partition gets only ≈ 1 220, so the maximum is probably a normal tenant's partition,
     **≈ 2 400** (40/s x 60 s).
   - baseline / payload: ≈ 2 400.
   - cardinality: the heavy tenant's partition, ≈ 12 000 (200/s x 60 s).
6. **Producer queue, top tenant's share (max over the window):**
   - flood-off ≈ 1000 / 1200 = **0.83**.
   - flood-on ≈ 40 / 220 ≈ **0.2**: a normal tenant is now the biggest, and the flood holds only 20/s.
   - baseline ≈ 0.2. payload / cardinality ≈ 200 / 400 = **0.5**.
7. **Redis CPU:** flood-on adds about 1000 limiter scripts/s x 19.5 ms per 1000 (step 3b) ≈ **+2 % of a core**.
   flood-off adds about 1000 idempotency begin/complete pairs/s instead, which I guess is similar (+2-4 %). Both stay
   far below 50 %.
8. **Processor lag (`proc_lag_max`):** this is the least certain prediction, because I do not know the processor's
   ceiling on this host. My guess is that it merges well above 1200 events/s. If so, the lag in flood-off peaks below
   a few thousand messages and drains within seconds after the flood, and it is ≈ 0 in every other variant. If the
   lag instead grows all through the flood, the processor's ceiling is below 1200/s on the hot partition, and that
   would be the finding.
9. **payload:**
   - 0 429 (within its rate). Normal-tenant ratio within 0.8-1.2.
   - `kafka_kb_s` grows **≈ 15-20x** over baseline. The baseline is ~200 events/s x ~0.2 KB ≈ 40 KB/s, and payload
     adds 200 x 3.6 KB ≈ 720 KB/s. The producer compression is `none` by default, so the padding is sent as it is.
10. **cardinality:**
    - 0 429, normal-tenant ratio within 0.8-1.2, API CPU like payload.
    - `proc_state_max` up by about **12 000 types x 7 window entries ≈ 84 000** (windows 1 min, 1 h, 5 min sliding by
      1 min: 1 + 1 + 5 entries per event). The 1 h-window entries stay after the run.
11. **What I expect NOT to change:** the normal tenants' admitted rate (40/s each) in every variant; zero limiter
    fallbacks; zero dropped iterations.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | A fresh ingest-api per run on :8001: `node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js`, `LIMITER_ALGORITHM=token`, `LIMITER_MODE=direct`, `RATE_LIMIT_ENABLED=false` only in flood-off; pinned to cpus 0,6. Payload cap 4 KB and in-flight bulkhead 64 always on |
| Downstream        | the `make up` pipeline: Kafka `events.raw` (events keyed by tenant), processor (windows 1m, 1h, 5m/1m), sink-clickhouse; not pinned |
| Tenants           | r2_n0..4 (limit 200, burst 400, send 40/s), r2_flood (20/20, sends 1000/s), r2_heavy (200/200, sends 200/s) |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, k6 `constant-arrival-rate` (one scenario per normal tenant + one extra), through `loadtests/k6/runner.sh`, pinned to cpus 1,2,3,7,8,9 |
| Matrix            | 5 variants (baseline, flood-off, flood-on, payload, cardinality) x 3 repeats, rotated; 90 s each (20 s pre, 60 s flood, 10 s post); about 28 min; no probe runs |
| Dashboard         | [R2 - Noisy neighbor](../../../../infra/observability/dashboards/stage-5/R2%20-%20Noisy%20neighbor.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: admin-api, Prometheus, the built ingest-api, nothing on :8001. Then seed the tenants.
2. For each repeat, for each variant (rotated):
   - start a fresh node and rest 10 s;
   - run k6 for 90 s;
   - wait 12 s so the lag after the flood is visible;
   - write one `summary.tsv` row: normal-tenant p50/p99 per window from the k6 sub-metrics, the extra tenant's
     202/429 counts, and the CPU, partition, lag, state and queue numbers from Prometheus over the flood window;
   - stop the node.
3. The headline is the ratio `flood_p99_ms / pre_p99_ms` per run, reported as the median and range of 3 repeats per
   variant. The flood-off and flood-on ratios are compared with baseline's ratio, which is the noise band. I also
   report the absolute flood-window p99 of each variant next to baseline's in the same repeat.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - in baseline, payload or cardinality: any limiter fallback, or event-loop lag p99 above 20 ms (then the node was
     saturated for some other reason);
   - k6 cpus busy above 70 %;
   - processor lag already above 1000 at the start of a run (the previous run had not drained);
   - normal tenants' non-202 responses above 0.1 % in baseline.

   In flood-off, event-loop lag and normal-tenant errors are results, not reasons to discard. A discarded run is
   re-run, not dropped silently.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
