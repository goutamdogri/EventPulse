# R7 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 5 says a config change reaches every node through `config.changed`, with the cache TTL (5 min ± 20 %) as the
safety net, so a lost invalidation is "bounded by 6 min". That bound was argued from the code, not measured. R7
lowers a tenant's limit under load and measures, per node, how long the old limit keeps working in four cases:
invalidation on time, delayed by 20 s, and lost with two TTLs. The answer tells me what staleness I can promise. It
also tells me whether limits deserve a shorter TTL than descriptive config, given what each second of staleness costs
in requests let through.

## Hypothesis

- With invalidation working, the new limit applies within the outbox relay + Kafka + consumer delay: well under a
  second.
- A delayed message delays the change by exactly that much. A node cannot detect it, because its consumer looks
  caught up.
- A lost message leaves the old limit in force until the cache entry expires: at most TTL × (1 + jitter), and on
  average about one TTL for a change at a random time.
- During that time the tenant keeps getting its old rate, so a limit lowered during an incident protects nobody until
  the staleness ends.

## Predictions (written before the run)

Notation: change at 15 s into the run; 500 req/s total; old limit 1 000/s, new 100/s burst 100; jitter j = 0.2; entries
first loaded at about 0 s; per node, a request every 4 ms.

1. **on**: staleness **50-300 ms** on both nodes. The relay is woken by LISTEN (no 200 ms poll wait), then
   Kafka produce, then the consumer fetch. `inval_lag_p99_ms` agrees within about 50 ms. Both nodes within about
   50 ms of each other. `excess` ≈ 400 × 0.2 ≈ **20-120**.
2. **delayed**: staleness ≈ `relay_paused_ms` + 50-300 ms ≈ **20-21 s** on both nodes. `caught_up` stays 1 throughout;
   no gap flush. `excess` ≈ 400 × 20 ≈ **8 000**.
3. **lost-ttl30**: the entry in force at the change was loaded at about 0 s and expires at 30 × U(0.8, 1.2) = 24-36 s.
   Through L2, both nodes see about the same expiry. Staleness = expiry − 15 s ∈ **[9, 21] s**, mean ≈ **15 s**.
   `excess` ≈ **6 000** (range 3 600-8 400). Never above the bound of 36 s − 15 s = 21 s.
4. **lost-ttl10**: the entry in force at 15 s was (re)loaded at 8-12 s and expires 8-12 s later. Staleness ∈ **[0, 9]
   s**, mean ≈ **5 s**, `excess` ≈ **2 000**. In general: for a change at a random time, mean staleness ≈ TTL / 2 to
   TTL, bound TTL × 1.2.
5. **First 429** comes ≤ 0.5 s after the staleness ends on each node. The node with the new limit drains the
   100-token bucket at 250 req/s in about 0.4 s.
6. **What I expect NOT to change**: no 429 before the change in any run; no gap flushes; `resp_other` 0; the lost
   variants show 0 invalidation events.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | 2 ingest-api nodes, :8001 on cpus 0,6 and :8002 on cpus 4,10, restarted per run; `AUTH_SOURCE=postgres`; cache defaults (full, jitter 0.2, L2 redis-cache) |
| Variants          | on (invalidation on, TTL 300 s); delayed (on + outbox-relay SIGSTOP until change + 20 s); lost-ttl30 (`CFG_INVALIDATION=off`, `CFG_TTL_MS=30000`); lost-ttl10 (off, 10000) |
| Change            | k6 scenario at 15 s: PUT /v1/admin/tenants/r7_t/limits 1 000/s burst 1 000 → 100/s burst 100 |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, tenant r7_t, k6 `constant-arrival-rate` 500 req/s alternating nodes, pinned to cpus 1,2,3,7,8,9 |
| Matrix            | 4 variants × 3 repeats = 12 runs of 60 s, rotated; limits restored and `cfg:r7_t` deleted before each run; about 16 min |
| Dashboard         | [R7 - Stale config](../../../../infra/observability/dashboards/stage-5/R7%20-%20Stale%20config.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: :8001 and :8002 are free, outbox-relay is on :8021, admin-api and redis-cache are up. Seed r7_t.
2. Per repeat and variant (rotated):
   - restore 1 000/s and delete `cfg:r7_t` from L2;
   - start both nodes and wait 5 s;
   - delayed only: freeze the relay and start the thaw timer;
   - run k6 for 60 s (the change at 15 s);
   - write one `summary.tsv` row (staleness and first 429 per node, relay pause, excess, server-side lag, events,
     loads);
   - stop the nodes.
3. Headline: per variant, the median and range of 3 repeats of `stale_ms` (the max of the two nodes) and `excess`;
   lost variants compared with their bound of TTL × 1.2 minus the time already elapsed.
4. Discard criteria, decided now:
   - any 429 before the change;
   - `resp_other` > 0;
   - dropped iterations > 0;
   - no `r7_change_epoch` (the PUT failed);
   - delayed: `relay_paused_ms` outside 18-23 s.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
