# R6 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Tenant config is read on every ingest request through a two-level cache. Stage 5 gave that cache four defenses
(single-flight, jitter, refresh-ahead, cross-node lease) and made all of them the default, without measuring what
each one removes. R6 lets the cache expire under load with each defense added in turn. It counts the Postgres
queries per expiry, for one hot key and for 200 keys that expire together. The answer tells me which defenses are
essential and which are insurance. It also tells me whether the defaults (origin concurrency 16, pool 4, jitter
±20 %) are sized right.

## Hypothesis

- Without protection, every request that arrives while a hot key is being reloaded runs its own identical query: a
  burst of about rate × load time per node at each expiry.
- Identical TTLs make keys that were loaded together expire together, so a cold start repeats as a wave every TTL.
- Single-flight cuts the hot-key burst to one query per node. Jitter spreads the waves out. Refresh-ahead and the
  cross-node lease cut it further, to about one per expiry in total, with no request waiting.

## Predictions (written before the run)

Notation: 2 nodes; per-node rate r; load time d ≈ 20 ms (Toxiproxy) + about 2 ms; TTL 10 s, 60 s runs, so **6
waves** (cold start + 5 expiries); per node: pool 4 connections, origin concurrency 16.

**Part H (one tenant, 1000 req/s, r = 500/node):**

1. **naive**: per wave ≈ 2 × r × d = 2 × 500 × 0.022 ≈ **22 loads**. Each node starts about 11 before its first load
   finishes. The pool (4) makes the later ones wait, but no new loads start once L1 is filled. So per run ≈
   **130** (range 80-200). The cap per node is 16, so never more than 32 per wave.
2. **sf**: **2 per wave** (one per node; both miss L2 at the same instant), so **≈ 12 per run**. `coalesced` ≈ naive's
   loads − 12, about 120 per run.
3. **sf-jitter**: same as sf, **≈ 12** (one key: jitter moves the expiry, it does not split it).
4. **full**:
   - **≈ 6 per run** (1 per wave), or even fewer: XFetch starts a background refresh a few tens of ms before the
     expiry, because at 500 req/s/node some request almost surely draws one in the window.
   - The cross-node lease keeps it to one node.
   - `refresh_ahead` ≈ 5, `slow_reqs` ≈ only the cold start.
5. **Waiting requests (slow > 15 ms):**
   - naive and sf: ≈ 2 × r × d ≈ 20 per wave, so **≈ 120 per run**.
   - full: ≈ 20 (cold start only).

   p99 does not move (120 / 60 000 = 0.2 % of requests). p99.9 does: about 20-30 ms in naive and sf, and the normal
   value (a few ms) in full.

**Part M (200 tenants at 2.5 req/s each, 500 req/s):**

6. **Loads per run ≈ 200 × 6 ≈ 1 200 in every variant** (±15 %). Per key, the rate is too low to stampede (2.5 ×
   0.022 ≈ 0.05), and XFetch rarely fires for a key with 2.5 req/s. Only about 20 % of the duplicate loads across
   nodes are removed by the lease in `full`.
7. **The waves:**
   - naive and sf (jitter 0): all 200 keys were first loaded within about 0.4 s, so they expire within 0.4 s. That
     gives a demand of about 500 loads/s, against a supply of 2 nodes × 4 connections / 22 ms ≈ 360 loads/s.
     `peak_loads_s` ≈ **300-360** (capped by the pools), `load_p99_ms` ≈ **40-80** (pool waits), `inflight_max` up
     to 16 per node in the cold wave.
   - sf-jitter and full: from the second wave on, spread over ±2 s, about 50 loads/s. `peak_loads_s` ≈ **60-120**
     (the cold wave is still a spike), `load_p99_ms` ≈ **22-30**.
8. **0 errors** everywhere (the 1 s queue timeout is never reached). `stale_served` 0. Dropped iterations 0.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | 2 ingest-api nodes, :8001 on cpus 0,6 and :8002 on cpus 4,10, restarted per run; `AUTH_SOURCE=postgres`, `AUTH_CACHE_TTL_MS=3600000`, `CFG_TTL_MS=10000`, L2 redis-cache; origin concurrency 16, cache pool 4 (defaults) |
| Variants          | naive (`CACHE_MODE=naive`); sf (`singleflight`, jitter 0); sf-jitter (`singleflight`, jitter 0.2); full (`full`, jitter 0.2: + XFetch beta 1, cross-node lease 2 s / wait 500 ms) |
| Database          | DATABASE_URL through Toxiproxy `pg` (:15434 → postgres:5432), +20 ms per reply (latency toxic, downstream) |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`; H: 1 tenant at 1 000 req/s; M: 200 tenants at 500 req/s total, round-robin over tenants and nodes; k6 `constant-arrival-rate`, pinned to cpus 1,2,3,7,8,9 |
| Matrix            | 2 parts × 4 variants × 3 repeats = 24 runs of 60 s, rotated; each run starts cold (fresh nodes, `cfg:*` deleted from L2); about 32 min |
| Dashboard         | [R6 - Cache stampede](../../../../infra/observability/dashboards/stage-5/R6%20-%20Cache%20stampede.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: :8001 and :8002 are free, the Toxiproxy proxy `pg` exists, redis-cache and admin-api are up. Seed the
   201 tenants once, then set the +20 ms toxic.
2. Per repeat, part and variant (rotated):
   - delete `cfg:*` in L2 and start both nodes;
   - run k6 for 60 s;
   - write one `summary.tsv` row (origin loads and loads per wave, peak loads/s, coalesced, refresh-ahead, lease
     waits, in flight, queued, load p99, k6 p99.9 and slow requests);
   - stop the nodes.
3. Headline: per part and variant, the median and range of 3 repeats of `loads_per_wave`, `peak_loads_s`,
   `load_p99_ms` and `slow_reqs`.
4. Discard criteria, decided now:
   - dropped iterations > 0;
   - any 401 / 429 (`resp_other` > 0: the seeding or limits are wrong);
   - `stale_served` > 0;
   - event-loop lag p99 above 20 ms.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
