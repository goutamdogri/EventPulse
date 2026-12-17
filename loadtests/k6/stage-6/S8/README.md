# S8 Tenant migration under load

Why this experiment and what I expect: see `notebook/stage-6/experiments/S8/Explanation.md`

S8 moves one busy tenant from shard s1 to shard s2 with the real migrator (`services/tenant-migrator`) while the
tenant keeps writing. The states are PLANNED → COPYING → DUAL_WRITE → VERIFYING → CUTOVER → CLEANUP → DONE. Then it
checks that every write is on s2 exactly once. `driver.mjs` does one run:
- It seeds the tenant: 200,000 alert transitions plus one row in every other tenant table, and two neighbour
  tenants (one on s1, one on s2).
- It starts writers through real `ShardRouter`s:
  - 3 routers that follow the shard map (poll 1 s);
  - 1 stale router that never polls, so it learns about the move only from a fence error;
  - 1 writer per neighbour.
- It plans the migration and starts the migrator. In the crash variants it restarts the migrator after a crash.
- It counts lost, duplicated and misrouted writes.

`analyze.py jsonrow` turns each run's JSON line into a summary row.

## 1. Run the server

`make up` (pg-directory, the shards s1..s4 behind PgBouncer :6432, Prometheus). Then stop the tenant-migrator that
`make up` started (`kill $(cat .run/tenant-migrator.pid)`). It would claim the runs' migrations, and `run.sh` needs
port :8100, which Prometheus scrapes as job `eventpulse-tenant-migrator`.

`run.sh` builds `services/tenant-migrator` and its packages, then for every run `driver.mjs` starts its own migrator
with:
- `MIGRATOR_ONLY=<this migration>`, `REBALANCER=off`, `HOT_DETECT=off`, `MIGRATOR_CONCURRENCY=1`;
- `MIGRATION_LEASE_MS=3000`, `MIGRATION_BATCH=500`;
- `CATCHUP_MAX_ROWS=50`, `CATCHUP_STABLE_MS=500`;
- `CUTOVER_MAX_FREEZE_MS=3000`, `VERIFY_MAX_RETRIES=3`, `MIGRATION_SAFETY_PERIOD_MS=5000`;
- plus the variant's knob.

The driver, its routers and the migrator run pinned to cpus 3,9,4,10.

## 2. Run configuration

| Variant | Migrator setting | What it shows |
| --- | --- | --- |
| `full` | defaults | the whole state machine under writes: 0 lost, 0 duplicated, freeze, p99 |
| `throttled` | `MIGRATION_ROWS_PER_S=5000` | a slower copy against a smaller hit on neighbours |
| `no-fencing` | `MIGRATION_FENCING=off` | no freeze, no moved fence: stale and lagging routers keep writing to s1 after the flip, and those writes are lost |
| `capture-off` | `MIGRATION_CAPTURE=off`, `MIGRATION_HOLD_AT=DUAL_WRITE` | writes made during the copy never reach s2 (diffed, then aborted) |
| `crash-<point>` × 7 | `DEBUG_FAULTS=true FAULTS=migrator:<point>`; restarted 1 s after the SIGKILL without the fault | recovery from each state |

The crash points are `after-capture-before-state`, `mid-copy-batch`, `mid-catchup`, `mid-verify`,
`after-freeze-before-drain`, `after-directory-flip-before-moved-fence` and `mid-cleanup`.

Per run:
1. Seed the tenants.
2. Write for 10 s before the migration.
3. Plan the migration and run it to DONE or ABORTED. For capture-off, stop at DUAL_WRITE in sync.
4. Write for 10 s more.
5. Stop the writers, check the results, and delete the run's tenants everywhere.

11 variants × 3 repeats, with the order rotated: 33 runs, about 38 min.

Knobs: `VARIANTS`, `REPEATS`, `SOURCE`, `TARGET`, `SEED_ROWS`, `BUSY_WRITERS`, `WRITER_PAUSE_MS`, `STALE_PAUSE_MS`,
`NEIGHBOUR_PAUSE_MS`, `PRE_S`, `POST_S`, `ROWS_PER_S`, `SAFETY_MS`, `RESTART_MS`, `TIMEOUT_S`.

## 3. Instrumentation needed

- **Already there, migrator** (job `eventpulse-tenant-migrator`, :8100, 5 s; counters restart with a crashed
  process):
  - `ep_migration_state`
  - `ep_migration_rows_copied_total{table}`
  - `ep_migration_changelog_lag_rows`
  - `ep_migration_duration_seconds{phase}`
  - `ep_migration_freeze_seconds`
  - `ep_migration_verify_total{phase,result}`
  - `ep_migration_cutover_total{result}`
  - `ep_migration_cleanup_rows_deleted_total`
  - `ep_migration_handler_errors_total{state}`
- **ADDED BY S8, driver.mjs**: textfile `infra/compose/textfile/ep_s8.prom`, job `node`, removed at the end.
  - `ep_s8_writes_total{group,shard}`
  - `ep_s8_write_errors_total{group}`
  - `ep_s8_write_p99_ms{group}` (last 5 s)
  - `ep_s8_migration_state{variant,state}`
  - `ep_s8_run_active{variant,rep}`
  - The same file carries the driver's router metrics: `ep_fenced_writes_total{shard,reason}`,
    `ep_shard_tx_duration_seconds`, `ep_shard_map_epoch`, and the others.
- **Per run, in the result JSON** (from the directory and the shards, so it survives crashes):
  - lost, duplicated and extra writes (the writers' live seqs against the target);
  - writes committed on s1 after the flip;
  - the source fence state;
  - seconds per state (from `migration_transitions`);
  - `rows_copied`, `rows_per_s`, `freeze_ms`, `verify_failures`;
  - p99 before and during the migration for the busy writers and both neighbours.
- Postgres `pg_stat_database_xact_commit`, node_exporter `node_cpu_seconds_total`.
- No service code changes.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Committed writes per group and shard | the moment each writer switches shard; the stale router's misrouted writes with fencing off |
| 1 | Fenced writes | frozen retries at the cutover, the stale router's EP001 |
| 1 | Write p99 by group | the cost for the tenant and its neighbours |
| 1 | Failed writes | writes the router could not save |
| 1 | Migration state, freeze length | where the run is, how long writes stopped |
| 2 | Rows/s, changelog lag, verification, phase time, handler errors, shard tx p99 | the state machine's own numbers |
| 3 | CPU, Postgres transactions | resource side |
| 4 | Run active, migrator up | which run, and that only the crash variants kill the migrator |

## 5. Run it

```bash
cd loadtests/k6/stage-6/S8
DRY_RUN=1 ./run.sh                                                          # the plan
VARIANTS="full" REPEATS=1 SEED_ROWS=20000 RESULTS_NAME=s8-trial ./run.sh    # plumbing trial, about 1.5 min
./run.sh                                                                    # the experiment, about 38 min
```

Results go to `results/<RESULTS_NAME>/`:
- `runs.tsv`: test id, variant, start and end epoch, verdict.
- `env.txt`.
- `summary.tsv`: one row per run.
- `runs/`: the result JSON, the driver log, and the migrator log of every start.

The verdict is `ok`, `NOT_DONE`, `TIMEOUT`, `CRASH_NOT_HIT` or `DRIVER_ERROR`.

## 6. What this script changes on my machine

- Rebuilds `dist/` of `services/tenant-migrator` and its packages (git-ignored).
- Per run, creates three tenants `s8_*`, `s8n_*` in pg-directory and on s1 / s2, plus a migration row. After the
  run, it deletes the tenants' rows, capture rows, changelog and fence on both shards, and their placements. The
  migration and its transitions stay in `tenant_migrations` as history; one that did not finish is marked ABORTED.
- Writes `infra/compose/textfile/ep_s8.prom` (removed at the end).
- No sudo, no containers, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S8 - Tenant migration under load.json` (Dashboards -> New
-> Import, then pick the Prometheus datasource). Zoom to one run with the epochs in `runs.tsv`; `plan_epoch` and
`flip_epoch` are in `summary.tsv`. The numbers to quote are in `summary.tsv`. The panels show when things happened.
