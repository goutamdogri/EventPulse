# S9 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Step 9 built a rebalance orchestrator and measured one add / drain with a SIGKILL in the middle (SHORT=1, 30
tenants: 7 moved in 13.4 s, about 2.7 s per tenant, freezes under 40 ms, no failed request). I want to repeat that
with more tenants and every way a drain can be interrupted: killed, paused, aborted. I also want to compare batch
sizes. That will let me write the topology part of the sharding report with measured numbers:
- how many tenants a 4th shard takes;
- how long adding and removing take;
- what users see;
- whether a half-done change can be resumed, or rolled back to a consistent state.

## Hypothesis

- Adding shard 4 to 3 moves about a quarter of the tenants, and nothing moves between the old shards.
- Removing a shard needs a drain that tolerates failure midway:
  - a killed migrator resumes the plan by itself once its leases expire;
  - a pause stops only new batches;
  - an abort leaves every tenant on exactly one shard, the one the directory names, and a new plan finishes the job.
- Users see at most a short freeze per moved tenant and no errors.

## Predictions (written before the run)

Setup: 80 tenants over s1..s3, Zipf sizes (biggest 20,000 alert transitions), 300 ingest events/s and 50 admin
writes/s, phases of 30 s.

1. **Tenants moved by add-shard.** About 80 / 4 = 20, binomial noise ± 4: between 14 and 26 in every run. The
   `ring_expected_fraction` is about 0.25 (tenant ids are random per run, so each run is a different draw). Drain
   plans the same tenants back. Tenants on s4 after add = add_moved.
2. **Plan time, none** (batches of 5, 2 in parallel). Per tenant 2.5-4 s (released → flip; the earlier run had 2.7 s
   p50 and 4.2 s p99), so 20 tenants ≈ 20 × 3 / 2 ≈ 30 s, range 25-45 s. The drain is about the same.
3. **fast** (batches of 10, 4 in parallel):
   - Plan time about half of none: 15-25 s.
   - Per-tenant time slightly higher, because 4 copies compete on the same shards.
   - Freeze max a little higher.
   - Admin p99 during the moves a few ms above none.
4. **kill.**
   - The migrator is down 3 s. The killed process's migration leases (15 s) and the rebalancer lease (15 s) must
     expire, so the next tenant moves about 10-15 s after the restart.
   - The drain takes about 12-18 s longer than none.
   - 0 failed requests, placement check all right.
5. **pause.**
   - The 0-2 tenants already moving finish while the plan is paused (`moved_while_paused` 0-2).
   - After resume, the next move starts within about 1 s (rebalancer tick 500 ms) and completes within one
     per-tenant time (about 3-4 s).
   - The drain is only DOWN_S (3 s) + about 1 s longer than none.
6. **abort.**
   - Kept: the tenants moved before the interruption (about 1/3 of the drain, about 7) plus any of the 0-2 moving
     ones that were already past their flip.
   - Rolled back: the rest, about 13.
   - The placement check after the abort and at the end: all tenants right, 0 wrong, 0 on several shards, 0 on none.
   - The second drain plan moves the remaining about 13 tenants in about 20 s and retires s4.
7. **Users** (all variants):
   - Admin and ingest error rate 0 in every phase.
   - Admin p99 within about 5 ms of the baseline in add and drain phases, max about the largest freeze (under
     100 ms).
   - Ingest p99 unaffected: ingest only reads API keys from the shards.
8. **Guard rails.** No automatic pause at this load. If one happens, the tool stops with an error (the plan is
   PAUSED), and the run shows up as `TOOL_FAILED`.

## Setup (planned)

- Machine: 12 threads, 14 GB RAM, dev stack from `make up`: core Postgres (s1), pg-shard-2..4 (s4 spare),
  pg-directory, PgBouncer, Kafka, Schema Registry, Redis, Prometheus.
- `tools/rebalance-report` starts admin-api (:8020), ingest-api (:8000, `AUTH_SOURCE=postgres`) and tenant-migrator
  (:8100) from their builds.
  - Migrator: safety period 5 s, rebalancer tick 500 ms, default leases 15 s, default guard rails.
  - The tool and the services run on cpus 3,9,4,10.
- Load: Zipf (s = 1) over the tenants, 300 ingest events/s and 50 admin config writes/s, open loop.

## Method (planned)

1. Variants none, fast, kill, pause, abort; 3 repeats with the order rotated; 15 runs.
2. Each run: seed 80 tenants, then the phases baseline → add-shard s4 → steady → drain-shard s4 → after (hold phases
   30 s). The drain is interrupted after 1/3 of its tenants moved: none / fast nothing, kill a SIGKILL plus a restart
   after 3 s, pause 3 s, abort followed by a second drain plan.
3. Numbers come from each run's report JSON, flattened into `summary.tsv`:
   - plans from the directory;
   - latencies and errors from the tool's own client per phase;
   - fenced writes and routings from Prometheus;
   - the placement check: every shard scanned for each tenant's `tenants` row against the directory.
4. A prediction holds if all 3 repeats of a variant fall in its range. The placement and error predictions must hold
   exactly.
5. Discard rules, decided now:
   - verdict `TOOL_FAILED` or `NO_REPORT`;
   - a run where a guard rail paused a plan (`TOOL_FAILED` with a PAUSED plan in the log), counted and reported
     separately.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
