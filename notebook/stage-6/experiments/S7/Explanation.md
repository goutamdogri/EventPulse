# S7 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 6 step 5a built three reshard strategies for the Redis rings (immediate, dual-read with migrate-in, drain then
move). The integration test showed the bounds on one tenant. I want to see them under real load, with many tenants
over their limit and a cache that the L1 does not hide. That will let me decide two things:
- Whether dual-read is worth being the default.
- Whether removing a node ever needs the drain mover, or whether the dual-read window is enough when the node is
  still reachable.

## Hypothesis

Keys that move lose their state.
- With immediate cutover, every moved tenant's bucket starts full, so the limiter lets `burst` extra requests through
  per moved tenant. Every moved cache entry costs one origin load.
- Dual-read and drain carry the state, so the accepted rate stays at the limit and the origin sees nothing extra.
- The price is a little latency, during a short window after each change.
- Data movement (S5, S6) is only half of the resharding cost. The other half is correctness: limits that are briefly
  not enforced, and a cold cache.

## Predictions (written before the run)

Load: 120 tenants × 12/s = 1440 req/s against a limit of 8/s each (burst 24). In steady state 960/s are accepted and
480/s are limited. Moved tenants (ring library, 256 vnodes): 27 of 120 on the limiter ring when rl-4 joins (22.5%;
theory 1/4). The same 27 move back when it leaves. On the cache ring, 37 of 120 `cfg:` keys move (theory 1/3), and
about a third of the 120 `key:` entries.

1. **Over-admission, immediate.**
   - Each moved tenant gets `burst` = 24 extra accepted requests: about 27 × 24 ≈ 650 extra, within 1-2 s of the add.
     The same happens again on the remove, because the old buckets on rl-1..3 have expired after 75 s.
   - In the 15 s window that is +4.5% accepted (14,400 → about 15,050).
   - Per moved tenant it is +20% (120 → 144), and in its first second it is 4× (8 → 32).
   - In the dual-read, drain and none runs, accepted per window stays within ±1% of 14,400. The difference between
     immediate and the others is about 650 ± 100, far above the noise.
2. **State counters.**
   - immediate: `ep_limiter_state_reset_total` about 27-54 per change (27 tenants, counted once per process that
     touches them; both processes do), and 0 migrated.
   - dual-read: 0 resets, and about 27 `migrated` per change (plus up to 27 `present` or `absent` from the second
     process).
   - drain: like dual-read on the add. On the remove the mover copies the buckets first, so the processes mostly see
     `present`.
3. **Cache, immediate.**
   - About 37 + 40 ≈ 77 origin loads on the add (up to about 150 if both processes miss before either has
     populated), against about 0 in steady state.
   - The L2 hit ratio barely moves: about 2,500 L2 lookups/s → 37,500 in the window, so 77 misses is a 0.2% dip. The
     cost scales with distinct keys moved, not with traffic.
   - On the remove: almost no origin loads, because the keys return to cache-1/2, which still hold the old entries
     (TTL 300 s).
4. **Cache, dual-read and drain.** About 0 extra origin loads, and `reshard_fallback{result="hit"}` about equal to
   the moved keys (77 to about 150).
5. **Latency.** p99 within ±2 ms of steady for all strategies. Dual-read adds one migrate round trip (DUMP / RESTORE,
   under 1 ms locally) once per moved tenant, which is too rare to reach p99 at 1440 req/s.
6. **Errors.** 0 5xx for every variant. Both nodes stay reachable, and `--force` only drops keys.
7. **Drain timing.** `ring drain --move --remove` takes a few seconds (the mover plus the settle time), so the
   remove lands a little later than t = 105 s. It still falls inside the `after_remove` window.

If immediate shows no spike in accepted requests, either the buckets somehow kept their state
(a bug in the immediate path), or the moved tenants were not over their limit.

## Setup (planned)

- Machine: 12 threads, 14 GB RAM, dev stack from `make up`.
- Ring nodes: redis-rl-1..4 (noeviction, 128 MB) and redis-cache-1..3 (allkeys-lru).
- Two ingest-api processes (:8001, :8002) on cpus 0,6. Settings:
  - `AUTH_SOURCE=postgres`, `REDIS_RINGS=on`
  - `LIMITER_ALGORITHM=token`, `LIMITER_MODE=direct`
  - `CACHE_L1_MAX_ENTRIES=16`
  - `RING_POLL_MS=2000`, `RING_DUAL_READ_WINDOW_MS=60000`
- k6 (constant arrival rate, 1440/s) on cpus 3,9,4,10.
- Ring memberships come from pg-directory and are changed with `tools/shard-migrator ring ...`.
- Before every run: ring reset, `FLUSHALL` on all ring nodes, and fresh processes.

## Method (planned)

1. Variants none, immediate, dual-read, drain; 3 repeats, with the order rotated per repeat. 12 runs of 165 s.
2. Per run, timeline:
   - 0-30 s: steady.
   - 30 s: add rl-4 and cache-3.
   - 105 s: remove them (`--force` for immediate and dual-read; `drain --move --remove` for drain).
   - Run until 165 s.
3. The numbers come from 15 s windows after each change, compared with the 15 s before it:
   - k6: accepted, limited, p99 and errors per window.
   - Prometheus: allowed for the S7 tenants, L2 hit ratio, origin loads, Postgres transactions, 5xx.
   - Over the whole run: resets, migrations and fallback hits.
4. A prediction holds if all 3 repeats of a variant fall in the predicted range.
5. Discard rules, decided now:
   - a run with dropped_iterations > 0 in a measured window;
   - a run where a ring command failed (status RING_FAILED);
   - a run where `redis_up` dropped for any ring node.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
