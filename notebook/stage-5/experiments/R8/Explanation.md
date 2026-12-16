# R8 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Authentication runs before any rate limit, so a flood of made-up API keys is limited by nothing but the key cache
and Postgres. Stage 5 caches unknown keys for 5 s (`AUTH_NEG_TTL_MS`) on the assumption that this protects Postgres.
R8 sends 1 500 bad keys/s next to a legitimate tenant, with keys that are always new and with keys that repeat, and
with negative caching on and off. It measures Postgres lookups, cache memory and the legitimate tenant's latency.
The answer tells me what negative caching actually protects against. It also tells me whether the auth path needs a
defense that works on unique keys (a checksum in the key, or a filter) before EventPulse is exposed to untrusted
clients.

## Hypothesis

- Requests with nonexistent keys miss the cache every time and each costs a Postgres lookup, unless the negative
  result is cached and asked for again.
- Negative caching therefore protects against repeated bad keys (misconfigured clients) and does nothing against unique
  ones (an attacker). Against unique keys it only adds memory: rate × negative TTL entries in L2, and a full L1.

## Predictions (written before the run)

Notation: bad rate b = 1 500/s; legit 200/s; negative TTL 5 s (jittered ±20 %); 60 s cells; L1 cap 10 000.

1. **auth_loads_s** (Postgres key lookups per second):

   | Cell | Lookups/s |
   | --- | --- |
   | random:neg | ≈ **1 500** |
   | random:noneg | ≈ **1 500**, within ±5 % of random:neg (negative caching saves nothing on unique keys) |
   | repeat:neg | ≈ 50 keys / 5 s ≈ **10/s** (8-15) |
   | repeat:noneg | ≈ **1 400-1 500** (single-flight joins only the rare concurrent requests: 30 req/s per key × 1 ms ≈ 3 %) |

   So negative caching cuts the lookups about 150× for repeated keys, and about 1× for random ones.
2. **neg_hits**:
   - repeat:neg ≈ 1 500 × 60 − 600 ≈ **89 000**
   - random:neg ≈ **0**
   - noneg cells ≈ 0
3. **L1 entries:**
   - random cells: **10 000** (the cap) within about 7 s, in both neg and noneg (the LRU only evicts when full)
   - repeat cells: ≈ **51**
4. **L2 keys** (redis-cache, on top of its baseline):
   - random:neg ≈ 1 500 × 5 ≈ **7 500** more keys, about **1-3 MB** more memory
   - random:noneg ≈ **0** more
   - repeat ≈ 50
5. **Node CPU:**
   - random cells: well above repeat:neg, about **2-3×**. Each bad request does an L2 GET, a lease, a Postgres query
     and an L2 write.
   - repeat:neg: about the same as the legit traffic alone plus a cheap 401 path.
6. **Legitimate p99:**
   - random cells: **+1-3 ms** over repeat:neg (shared CPU).
   - repeat:noneg: in between.
   - Legit 202s stay 100 % in every cell.
7. **pg_xact_s** moves with `auth_loads_s` (± the baseline from other services). Lookup p99 stays **≤ 5 ms**, and
   there are no 503s (4 pooled connections × about 1 ms ≈ 4 000 lookups/s capacity).
8. **What I expect NOT to change**: 0 dropped iterations; 0 bad-key 503s; event-loop lag p99 below 20 ms.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | 1 ingest-api on :8001, cpus 0,6, fresh per cell; `AUTH_SOURCE=postgres`; key cache defaults (positive TTL 30 s, full mode, L1 10 000, L2 redis-cache, pool 4) |
| Variants          | neg: `AUTH_NEG_TTL_MS=5000`; noneg: `AUTH_NEG_TTL_MS=1` |
| Patterns          | random: every bad key new; repeat: 50 bad keys in turn; both shaped like real keys (`epk_` + 43 chars) |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`; bad 1 500/s + legit 200/s (tenant r8_t), k6 `constant-arrival-rate`, pinned to cpus 1,2,3,7,8,9 |
| Matrix            | 4 cells × 3 repeats = 12 cells of 60 s, rotated; `key:*` deleted from L2 before each; about 15 min |
| Dashboard         | [R8 - Cache penetration](../../../../infra/observability/dashboards/stage-5/R8%20-%20Cache%20penetration.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: :8001 is free, redis-cache, admin-api and Prometheus are up. Seed r8_t.
2. Per repeat and cell (rotated):
   - delete `key:*` in L2 and start the node with the cell's negative TTL;
   - run k6 for 60 s;
   - write one `summary.tsv` row (Postgres lookups/s, commits/s, negative hits, L1 and L2 size, L2 commands/s, node
     CPU, legit and bad p99);
   - stop the node.
3. Headline: per cell, the median and range of 3 repeats of `auth_loads_s`, `l1_entries_max`, `l2_keys_max` and
   `legit_p99_ms`; the neg / noneg ratio of `auth_loads_s` per pattern.
4. Discard criteria, decided now:
   - dropped iterations > 0;
   - `legit_not202` > 0;
   - `resp_other` > 0 (anything but 401 / 503 for bad keys);
   - event-loop lag p99 above 20 ms.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
