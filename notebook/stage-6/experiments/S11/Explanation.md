# S11 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Step 8 measured one case: a tenant with 25 % of the routings put its shard at 1.875x the average, and moving it
brought the skew to 1.31. This experiment asks the general question. How much load skew does a heavy-tailed set of
tenants cause on a ring that balances tenant counts? And how much of it do a few directory overrides remove? The
answer lets me say when pinning is enough, how many pins it takes, and whether the alert
`ShardKeyBalancedLoadImbalanced` (load skew > 1.5 with tenant skew < 1.2) catches the case.

## Hypothesis

Heavy-tailed tenant sizes make the ring imbalanced in load even when it is balanced in key count. Pinning the large
tenants through directory overrides fixes it.

## Predictions (written before the run)

Setup for the maths: 120 tenants, 3 active shards. Ring placement is treated as random (each tenant lands on any
shard with equal chance). Tenant i gets weight (1/i^s) / H, where H = Σ 1/i^s over the 120 tenants. The numbers come
from 4000 simulated placements with the same pin rule as the driver: heavy = share ≥ 2 %, heaviest first, at most 10
pins, pin only if it lowers the busiest shard.

| s | top tenant | heavy tenants | ring load skew, median (10-90 %) | pinned load skew, median (10-90 %) | pins, median (range) |
| --- | --- | --- | --- | --- | --- |
| 0 | 0.8 % | 0 | 1.13 (1.05-1.25) | the same, no pins | 0 |
| 1.0 | 18.6 % | 9 | 1.37 (1.16-1.66) | 1.03 (1.02-1.10) | 3 (0-7) |
| 1.2 | 27.2 % | 8 | 1.53 (1.26-1.89) | 1.16 (1.08-1.25) | 2 (0-5) |

1. **Key skew** is the same for every s and variant: about 1.1 (1.05-1.25). The ring does not look at load, and the
   few pins barely change the counts.
2. **Load skew, ring**: grows with s. At s = 1.2 at least 2 of the 3 repeats are above 1.3; at s = 0 all 3 are
   below 1.3. Each repeat is one placement, so 3 repeats only sample the spread in the table.
3. **Load skew, pinned**: in each repeat, below the ring run of the same repeat for s = 1.0 and 1.2, and below 1.3.
   For s = 0 there are no pins and pinned = ring within noise (±0.05).
4. **Measured vs expected**: the measured load skew is within ±0.05 of the expected one (from the weights and the
   placement), because each run has about 67,000 measured transactions.
5. **The hot shard**: at s ≥ 1 in ring runs it is the shard of the top tenant in about 90 % of the cases (so in
   most repeats). The driver's hot shard and Prometheus' `topk` of `ep_shard_route_total` name the same shard in
   every run (`hot_shard_match`, `prom_hot_shard`).
6. **Latency**: at 1500 transactions/s the hot shard takes at most about 0.6 × 1500 ≈ 900/s of one-row reads. That
   is well under what one Postgres instance handles. p99 on the hot shard is within 2x of the others. This setup
   shows the imbalance, not a saturated shard.
7. **The alert rule**: `ShardKeyBalancedLoadImbalanced` needs 15 minutes, so it cannot fire in a 60 s run. Its
   recording rules (5 m rate) show the ring s = 1.2 runs above 1.5 only when the run's own skew is above 1.5.
8. **Correctness**: 0 errors, 0 misplaced tenants (every tenant on the shard its override or ring position names),
   and fewer than 1 % dropped sends in every run.

## Setup (planned)

- Machine: 12 threads, 14 GB RAM.
- Dev stack from `make up`:
  - core Postgres = shard s1, pg-shard-2/3 = s2/s3, all behind PgBouncer :6432;
  - directory in pg-directory;
  - s4 spare.
- `driver.mjs` (Node 24) on cpus 3,9,4,10, with the real `@eventpulse/shard-router`: `placeNewTenant` for
  placement, `DirectoryStore.setOverride` for pins, `withTenantTx` for the load. Pool size 64; at most 64
  transactions open.

## Method (planned)

1. Cells: s = 0, 1.0, 1.2 × ring, pinned; 3 repeats; the order rotated per repeat.
2. Per run:
   - place 120 fresh tenants (pins first in the pinned variant);
   - send 1500 tx/s for 60 s and measure the last 45 s;
   - remove every tenant, row and override.
3. Results per run:
   - from the driver: tenants, load share, expected share and p99 per shard; key, load and expected skew; hot
     shard; pins;
   - from Prometheus: hot shard by `topk`, route skew, p99 on the hot shard, commits per shard database.
4. A prediction holds if it holds in all 3 repeats, except where it is stated as "most".
5. Discard rules, decided now: a run with verdict `DRIVER_ERROR`, `ERRORS`, `DROPPED` or `MISPLACED`, or with the
   measured rate below 95 % of 1500/s.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
