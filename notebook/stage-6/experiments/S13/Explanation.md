# S13 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Step 5c measured one case: 4 shards, one +150 ms, and the gather waited for it. This experiment measures how the
gather latency depends on the number of shards, and what the per-shard timeout and the two modes turn a slow shard
into. It will let me state, with numbers, why EventPulse keeps cross-shard queries to rare admin listings and moves
cross-tenant aggregation to ClickHouse. It also checks that the router's timeout and partial handling behave as
documented.

## Hypothesis

A query across all shards has a p99 latency close to the worst shard's p99. It becomes more fragile as the number
of shards grows.

## Predictions (written before the run)

Setup for the numbers:
- One shard query through Toxiproxy takes about 1 ms (`count(*)` of a small table plus the proxy hop).
- 8 scatters in flight.
- N shards = the first N of s2, s3, s4, s1; s2 is the slow one.

1. **baseline**:
   - gather p50 1-3 ms for every N, rising slightly with N (more queries per gather on one event loop);
   - p99 < 10 ms;
   - 0 partial, 0 errors.
2. **tail** (each shard query slow with p = 0.5 %, +50 ms):
   - The fraction of gathers ≥ 25 ms (`slow_frac`) follows 1 - (0.995)^N: 0.50 %, 1.00 %, 1.49 %, 1.99 % for
     N = 1..4. It stays within ±30 % of that in every run; each run has thousands of gathers, so hundreds of slow
     ones.
   - p99: for N = 1 it stays fast (< 10 ms, since 0.5 % < 1 %). For N = 2 it sits at the boundary and may land
     either side. For N = 3 and 4 it is ≥ 50 ms (more than 1 % of gathers are slow).
   - p99.9 is ≥ 50 ms for every N.
   - The mean barely moves: about +0.25 ms × N.
3. **slow** (s2 +100 ms on every response):
   - s2 p50 100-110 ms; the gather p50 is 100-110 ms for every N.
   - The gather p99 is within 0.95-1.1x the worst shard's p99 (`gather_over_worst_shard_p99`).
   - The healthy shards' p99 stays < 10 ms. They answer fast and wait for nothing, but the request waits for s2.
   - Throughput is about 8 / 0.1 s = 80 gathers/s whatever N is.
4. **timeout-partial** (s2 latency uniform 50-250 ms, timeout 200 ms):
   - P(s2 late) = 50 / 200 = 25 %, so `partial_frac` is 0.20-0.30 for every N.
   - The gather p99 is capped near the timeout: 200-215 ms, and the max stays under 250 ms.
   - The gather p50 is about 150 ms (the median of the uniform).
   - N = 1 returns a partial answer with no rows a quarter of the time.
5. **timeout-strict**: the same latencies; `error_frac` 0.20-0.30 instead of partials; no partial results.
6. **Across all**: shard parts with result `error` = 0. Every non-timeout run has `partial` = `errors` = 0.

## Setup (planned)

- Machine: 12 threads, 14 GB RAM.
- Dev stack from `make up`, plus Toxiproxy (`make test-infra-up && make toxiproxy`): core Postgres (s1) and
  pg-shard-2..4 (s2..s4), each behind its Toxiproxy proxy.
- `driver.mjs` (Node 24) on cpus 3,9,4,10. It uses the real `ShardRouter.scatter` on a stub directory listing N
  shards, with a pool of 16 per shard.

## Method (planned)

1. 5 scenarios × 4 shard counts, 3 repeats, the order rotated.
2. Per run:
   - add the toxic if the scenario has one;
   - warm 3 s;
   - measure 20 s;
   - remove the toxic.
3. From every gather the driver records its time, whether it was complete, partial or an error, and each shard's
   time.
4. Results per run: gather p50 / p95 / p99 / p99.9 / max, the slow fraction vs the formula, per-shard and worst-shard
   p99, partial and error fractions.
5. A prediction holds if it holds in all 3 repeats, except the N = 2 p99 in `tail`, which is stated as ambiguous.
6. Discard rules, decided now:
   - a run with verdict `DRIVER_ERROR`;
   - a non-timeout run with partials or errors (`UNEXPECTED_PARTIAL`);
   - a run with any shard part of result `error`.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
