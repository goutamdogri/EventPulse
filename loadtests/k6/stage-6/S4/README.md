# S4 Partition pruning and retention

Why this experiment and what I expect: see `notebook/stage-6/experiments/S4/Explanation.md`

S4 does not use k6 or `runner.sh`. The questions are about the Postgres planner and storage, so the client is a Node
driver, `driver.mjs` (node-postgres from `packages/pg`), that times queries in a loop and reads `EXPLAIN (ANALYZE,
BUFFERS, FORMAT JSON)`. `run.sh` builds the tables with plain SQL, runs the retention operations with `psql`, and
the shared `loadtests/k6/analyze.py` turns every run into one summary row (`jsonrow`).

## 1. Run the server

No EventPulse service runs. `run.sh` uses S1's experiment-only Postgres (compose profile `s1`), starts it and stops
it at the end:

| Container | What | Port (host) | CPUs |
| --- | --- | --- | --- |
| `ep-pg-s1` | `postgres:15`, database `s1`, shared_buffers 128 MB, memory limit 3 GB (page cache included), max_connections 1100 | 5437 | cpuset `1,7,2,8`, quota 2 |

The tables (created by `run.sh`, dropped at the end unless `KEEP_DATA=1`):

| Table | Rows | Layout |
| --- | --- | --- |
| `ev_flat` | `ROWS` (20M) | plain table: `id bigint, tenant_id int, ts timestamptz, kind smallint, payload text(20)`, `PRIMARY KEY (id, ts)`, index `(tenant_id, ts)` |
| `ev_part` | the same rows | the same columns and indexes, `PARTITION BY RANGE (ts)`: 12 monthly partitions `ev_part_p2026MM` + `ev_part_default` (like EventPulse's partitioned tables) |
| `ev_many` | `MANY_ROWS` (2M) | the same, with 10 / 100 / 1000 / 5000 equal ranges over 2026; built, measured and dropped per run |

`ts` is spread evenly over 2026, so every month has about ROWS/12 rows; `tenant_id` is 0..999. The driver runs on
the host, `taskset -c 3,9,4,10` (`LOAD_CPUS`), connecting directly to the container IP. About 8 GB of free disk are
needed for 20M rows (the script checks).

Before the first run:

```bash
pnpm install                       # node-postgres for packages/pg, if not done
docker compose -f infra/compose/docker-compose.yml up -d --no-deps prom-server node-exporter grafana
```

## 2. Run configuration

Parts run one after the other, all repeats of a part before the next one (retention changes the tables, so it is
last). Variants rotate per repeat.

| Part | Variants | Load | Per run |
| --- | --- | --- | --- |
| `query` | 5 query shapes x `ev_flat` / `ev_part`: `key_hour` (tenant + one hour of ts), `key_month` (one whole month of ts), `tenant_latest` (a tenant's newest 20 rows, no ts), `by_id` (one row by id, no ts), `func_day` (`date_trunc('day', ts, 'UTC') = $1`) | 2 connections, closed loop, random values every call, unnamed statements (planned every call); one warm-up call before the window | 15 s, then 5 EXPLAIN ANALYZE with the values (custom plan) and 5 with `PREPARE` + `plan_cache_mode = force_generic_plan` |
| `many` | `ev_many` with 10, 100, 1000, 5000 partitions | probes: 5 new connections (first and second query, memory, locks of an unpruned query), 5 EXPLAIN each of a pruned query (custom and generic), an unpruned one, a single-row INSERT; then 1 connection looping the pruned query | 10 s loop + build and drop |
| `retention` | `delete` (`DELETE FROM ev_flat WHERE ts` in the month) vs `drop` (`ALTER TABLE ev_part DETACH PARTITION` + `DROP TABLE`); repeat r removes month r (January, February, March) from the table | a background reader (`key_hour`, 1 connection) during the operation | the operation, 60 s waiting for autovacuum, then a manual `VACUUM` |

3 repeats, 48 runs + setup, about 48 min (`DRY_RUN=1 ./run.sh` prints the plan).

## 3. Instrumentation needed

- **ADDED BY S4**, written by `driver.mjs` to `infra/compose/textfile/ep_s4_driver.prom` (labels `part, table,
  query, testid`): `ep_s4_ops_total{outcome}`, `ep_s4_latency_p50_ms`, `ep_s4_latency_p99_ms`,
  `ep_s4_latency_max_ms` (per second). Removed after every run.
- **ADDED BY S4**, `infra/scripts/pg-table-exporter.sh` (textfile `ep_pg_tablestat_s4.prom`, tables `ev_%`, partitions
  summed into their parent): `ep_pg_tablestat_bytes{table,kind=heap|indexes}`, `ep_pg_tablestat_partitions`,
  `ep_pg_tablestat_rows{kind=live|dead}`, `ep_pg_tablestat_vacuum_total{kind=auto|manual}`,
  `ep_pg_tablestat_vacuum_running{phase}`, `ep_pg_tablestat_vacuum_progress_ratio`,
  `ep_pg_tablestat_wal_bytes_total`, `ep_pg_tablestat_database_bytes`.
- `infra/scripts/pg-container-exporter.sh` (S1 options): `ep_pg_container_cpu_seconds_total`,
  `ep_pg_container_cpu_throttled_seconds_total`, `ep_pg_container_memory_bytes`,
  `ep_pg_container_disk_bytes_total{direction}`.
- `infra/scripts/pg-activity-exporter.sh` (S1): `ep_pg_activity_active_waits`, `ep_pg_activity_max_connections`.
- node_exporter: `node_cpu_seconds_total`.
- Measured by `run.sh` / the driver, not by Prometheus: load and index build times, sizes (`setup.tsv`); planning and
  execution time, partitions in the plan and scanned, `Subplans Removed`, buffers (EXPLAIN JSON); backend memory
  (`pg_backend_memory_contexts`) and relation locks (`pg_locks`) of a session; DELETE / DROP / VACUUM duration and
  WAL (`pg_current_wal_lsn()` before and after), sizes and dead rows before and after.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Query latency p50 / p99 per run | which query shapes partitioning helps or hurts |
| 1 | Table size on disk | DROP gives the space back, DELETE does not |
| 1 | Retention: background reader latency | the DETACH lock and the DELETE's load, seen by a reader |
| 2 | Dead rows, VACUUM running and progress | what DELETE leaves behind and how long cleaning it takes |
| 2 | WAL written per second | DELETE + VACUUM write a lot, DROP almost nothing |
| 2 | Partitions per table, database size | the partition count of each run, space given back |
| 2 | Backends waiting, by wait event | lock waits behind DETACH, IO during big scans |
| 3 | CPU, disk read/write, memory of pg-s1 | full scans, the 2-cpu quota, relation cache growth |
| 4 | Driver errors, CPU throttled, exporters alive | whether a run's numbers can be trusted |

## 5. Run it

From `loadtests/k6/stage-6/S4/`.

(a) Dry run: `DRY_RUN=1 ./run.sh`

(b) Plumbing trial (never quoted):

```bash
PARTS="query retention" REPEATS=1 ROWS=2000000 QUERY_S=5 AV_WAIT_S=5 RESULTS_NAME=s4-trial ./run.sh
```

(c) The full experiment:

```bash
./run.sh
```

(d) Other settings: `ROWS=50000000 ./run.sh` (needs about 17 GB free), `MANY_N="100 2000" PARTS=many ./run.sh`,
`QUERIES="by_id tenant_latest" PARTS=query ./run.sh`. With `KEEP_DATA=1` the tables and pg-s1 stay for looking
around by hand:

```bash
psql -h localhost -p 5437 -U "$POSTGRES_USER" s1 -c "EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM ev_part WHERE id = 42"
```

Results in `results/<RESULTS_NAME>/`: `setup.tsv`, one `summary-<part>.tsv` per part
(`python3 ../../analyze.py table --all results/<name>/summary-query.tsv`), `runs.tsv` (start/end epochs),
`env.txt`, `driver.log`, `exporters.log`, and `runs/<testid>.json` (the raw result; retention also
`<testid>-bg.json`, the background reader).

## 6. What this script changes on my machine

- Starts `ep-pg-s1` (docker compose, profile `s1`) and stops it at the end, also on Ctrl+C.
- Creates `ev_flat`, `ev_part` (+ partitions) and `ev_many` in database `s1` of pg-s1 and drops them at the end
  (about 6 GB of the volume `eventpulse-s1-pg-data` for 20M rows, freed again), unless `KEEP_DATA=1`.
- Writes `ep_s4_driver.prom`, `ep_pg_tablestat_s4.prom`, `ep_pg_activity_s4.prom` and `ep_pg_container_s4.prom` into
  `infra/compose/textfile/` (removed at the end).
- No sudo, no sysctl, nothing in the EventPulse databases.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S4 - Partition pruning and retention.json` (Dashboards ->
New -> Import, pick the Prometheus datasource). Set the time range from `runs.tsv`. Read row 4 (no driver errors,
exporters alive), then row 1 (latency per query shape and table; disk after retention), then row 2 (dead rows,
vacuum, WAL). Planning time and partitions scanned are only in `summary-query.tsv` and `summary-many.tsv`.
