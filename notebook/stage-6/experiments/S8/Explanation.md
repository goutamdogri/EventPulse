# S8 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 6 step 6 built the tenant migrator, and its integration tests pass on small tenants (about 3,000 rows). Here I
want to see it move a tenant big enough that the copy takes real time, under steady writes from several routers.
One of those routers is deliberately stale. I also want to break it on purpose: turn off capture, turn off fencing,
and kill the migrator in every state. That will tell me:
- whether I can trust the "no lost, no duplicated writes" claim;
- what a move costs the tenant and its neighbours (time, freeze, p99);
- whether each step of the state machine is really needed. A step is needed if turning it off loses writes.

## Hypothesis

- With every step on, a tenant moves with 0 lost and 0 duplicated writes, even when the migrator is killed in any
  state.
- Without fencing, a router on the old epoch keeps writing to the old shard after the cutover, and those writes are
  lost.
- Without change capture, the writes made during the copy are lost.

## Predictions (written before the run)

Load (closed loops, so these are estimates):
- 3 following writers at about 120 transactions/s each (one write transaction about 3 ms plus a 5 ms pause), so
  about 360/s.
- The stale writer at about 80/s.
- Each neighbour at about 80/s.
- Each transaction inserts 1 row, every 3rd also updates `tenant_config`, and every 5th deletes one row. That is
  about 1.5 captured changes per transaction, so about 660 changelog rows/s while the busy tenant is captured.

1. **full: correctness.** 0 lost, 0 duplicated, 0 extra in all 3 repeats. 0 busy writes committed on s1 after the
   flip. The source fence ends `moved`.
2. **full: time.**
   - COPYING of about 200,000 rows at 20,000-40,000 rows/s (500-row jsonb batches): 5-10 s.
   - The changelog collects about 660 × 7 ≈ 4,600 rows meanwhile. DUAL_WRITE drains them in 1-3 s.
   - VERIFYING under 2 s.
   - CUTOVER with a freeze of 150-400 ms (the step 6b tests measured about 206 ms).
   - Total from PLANNED to DONE about 15-25 s, including the 5 s safety period.
3. **full: p99.**
   - Busy writers: during the copy a little above before (+1-3 ms, from the capture trigger at about 40 us per row
     and the copy load). Their max is about the freeze (200-400 ms).
   - Neighbour on s1: +1-2 ms during the copy. Neighbour on s2: +1-2 ms (the upserts land there).
4. **full: fenced counts.**
   - `frozen`: about 440/s × 0.2-0.4 s ≈ 90-180 retried attempts at the cutover.
   - `moved`: a handful, about 1 per router whose map is behind. That includes the stale router, which corrects
     itself after its first EP001.
   - 0 failed writes.
5. **throttled (5,000 rows/s).**
   - COPYING about 40 s, about 5× longer, so about 26,000 changelog rows. DUAL_WRITE takes longer (5-10 s).
   - Neighbour p99 during the copy closer to before than in full.
   - Still 0 lost and 0 duplicated.
6. **no-fencing.** No freeze, and nothing stops writes to s1 after the flip.
   - The stale router writes to s1 for the rest of the run: about 80/s × (5 s cleanup wait + 10 s after) ≈ 1,000+
     writes misrouted and lost.
   - The following routers keep writing to s1 until their next poll (up to 1 s): about 0-360 more lost.
   - So lost is about 1,000-1,500 per run, and `misrouted_after_flip` matches it.
7. **capture-off.** Every write committed during the copy is missing on s2: about 360 + 80 = 440 tx/s × 5-10 s ≈
   2,000-4,500 missing `alert_transitions` rows, plus the updated `tenant_config` row. DUAL_WRITE "catches up"
   immediately because there is nothing to catch up. A real cutover would then fail verification. This variant stops
   before cutover, so the loss is measured directly.
8. **Crash variants: correctness.** All 7 points: 0 lost, 0 duplicated, DONE, exactly one crash and two migrator
   starts.
9. **Crash variants: time.** Each adds about 1 s (restart) + up to 3 s (lease expiry) + the redone part of the
   current state, so DONE comes about 4-8 s later than full. The exceptions:
   - `after-freeze-before-drain`: the tenant stays frozen while the migrator is down (about 4 s). The restarted
     migrator measures the freeze from the fence's time, finds it over 3 s, unfreezes and returns to DUAL_WRITE, then
     cuts over again. Busy writers see a max latency of 3-5 s; a few may fail if a retry passes 5 s.
   - `after-directory-flip-before-moved-fence`: the directory already points to s2 while s1 still says `freezing`.
     The routers re-read the placement every 4th frozen retry and go to s2, so there are no failed writes and a
     latency spike under 1 s.
   - `mid-cleanup`: correctness is unaffected; cleanup resumes and deletes the rest of the source rows.

If full shows any lost or duplicated write, the claim is wrong. That matters more than any timing number here.

## Setup (planned)

- Machine: 12 threads, 14 GB RAM, dev stack from `make up`. Shards s1 (the core Postgres) and s2..s4 sit behind
  PgBouncer :6432; the directory is pg-directory.
- Source s1, target s2. The tenant has 200,000 `alert_transitions` plus one row in each other tenant table.
- Migrator settings: lease 3 s, batch 500, catch-up done at ≤ 50 rows for 500 ms, max freeze 3 s, 3 verify
  retries, 5 s safety period.
- The driver (writers and routers) and the migrator run on cpus 3,9,4,10.

## Method (planned)

1. 11 variants: full, throttled, no-fencing, capture-off and 7 crash points. 3 repeats with the order rotated: 33
   runs.
2. Per run:
   - seed;
   - 10 s of writes;
   - plan and migrate, with crash variants restarted 1 s after the SIGKILL;
   - 10 s more writes;
   - check and clean up.
3. Correctness comes from the writers' own record of committed live seqs against the target: lost, duplicated,
   extra, and misrouted (committed on s1 after the flip).
4. Time comes from `migration_transitions`. p99 comes from the writers' latencies before and during the migration.
5. A prediction holds if all 3 repeats fall in the range. Correctness predictions must hold exactly.
6. Discard rules, decided now:
   - verdict `DRIVER_ERROR` or `TIMEOUT`;
   - a crash variant whose fault did not fire (`CRASH_NOT_HIT`; the point was not reached);
   - a run during which another migrator was claiming migrations (the preflight refuses to start then).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
