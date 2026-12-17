# S3 Replica lag and failover

Why this experiment and what I expect: see `notebook/stage-6/experiments/S3/Explanation.md`

S3 does not use k6 or `runner.sh`. It runs on the **real core pair** that every service uses: `ep-postgres` (primary)
and `ep-postgres-replica` (hot standby, asynchronous streaming replication, Stage 6 step 2a), with PgBouncer in front
(`eventpulse` = the primary, `eventpulse_ro` = the replica). The load comes from three tools:

- `pgbench` with `burst.sql` (50 rows of about 1 KB per transaction): the write burst;
- `driver.mjs` (Node, node-postgres from `packages/pg`): read-your-writes probes and the writer during a failover;
- `scripts/pg-failover.sh` (Stage 6 step 2a): the failover itself, the fence check, `pg_rewind` and the failback.

The shared `loadtests/k6/analyze.py` turns every run into one summary row (`jsonrow`, added in S2).

## 1. Run the server

The normal dev stack, with the core pair healthy:

```bash
make up                       # Postgres pair, PgBouncer, pg-directory, admin-api, monitoring
make pg-failover-status       # postgres primary, postgres-replica streaming, marker on postgres
```

| Container | What | CPUs |
| --- | --- | --- |
| `ep-postgres` | core primary, `postgres:15` | cpuset `1,7,2,8` (shared with the replica and the other databases), quota 2 |
| `ep-postgres-replica` | hot standby of `ep-postgres`; `hot_standby_feedback` and `max_standby_streaming_delay` come from `PG_HOT_STANDBY_FEEDBACK` / `PG_MAX_STANDBY_STREAMING_DELAY` | same |
| `ep-pgbouncer` | transaction pools `eventpulse` (primary) and `eventpulse_ro` (replica) | `0,6` |
| `ep-pg-directory` | the `core_primary` marker that `pg-failover.sh` moves | |
| admin-api (:8020) | writes the replication heartbeat every second, serves the ryw api variants, routes reads (`?consistency=eventual`) | |

pgbench and the driver run on the host, `taskset -c 3,9,4,10` (`LOAD_CPUS`), and connect to PgBouncer's container IP.

## 2. Run configuration

Four parts, run in this order in every repeat (failover last, because it is the only part that moves the primary);
the variants of a part are rotated per repeat.

| Part | Variants | Load | Per run |
| --- | --- | --- | --- |
| `lag` | `c2`, `c8`, `c32` (pgbench clients) | `burst.sql`, closed loop, through PgBouncer `eventpulse` | 45 s burst + 30 s drain |
| `conflict` | `fb-off-d30` (hot_standby_feedback off, max_standby_streaming_delay 30 s = the compose default), `fb-off-d5` (off, 5 s), `fb-on-d30` (on, 30 s) | 200 000 seeded rows; on the replica one `REPEATABLE READ` transaction reads the table, sleeps 40 s, reads again; meanwhile on the primary `UPDATE` of a quarter of the rows + `VACUUM (VERBOSE)` | about 50 s |
| `ryw` | `raw-d{0,5,20,100}-{idle,burst}`: insert on the primary, read on the replica after 0/5/20/100 ms; `api-{strong,eventual}-{idle,burst}`: `PUT` limits of a tenant on the core shard, then `GET` by default or with `?consistency=eventual` | raw: 4 parallel loops; api: 1 loop; `burst` = pgbench `burst.sql` with 8 clients in the background | 20 s |
| `failover` | `graceful` (`pg-failover.sh promote`: PgBouncer PAUSE, clean stop, promote), `crash` (`docker kill` of the primary, 3 s, then the same promote) | writer: 200 inserts/s through PgBouncer, 16 connections, open loop | 60 s, failure at 15 s; then fence check, `rebuild-replica` (pg_rewind) and the failback (promote + rebuild) |

3 repeats, 60 runs, about 66 min (`DRY_RUN=1 ./run.sh` prints the exact plan).

## 3. Instrumentation needed

- **ADDED BY S3**, written by `driver.mjs` to `infra/compose/textfile/ep_s3_driver.prom` (labels `part, variant,
  testid`): `ep_s3_ops_total{outcome}` (counter: fresh, stale, never_visible_5s, fresh_primary, fresh_replica,
  stale_replica, stale_primary, ok, err_<SQLSTATE>, skipped, reconnect), `ep_s3_latency_p99_ms`,
  `ep_s3_latency_max_ms` (per second). Removed after every run.
- Existing Stage 6 metrics: `ep:pg_replica_lag_seconds`, `ep:pg_replica_lag_bytes` (recording rules),
  `ep_pg_replication_replay_lag_seconds`, `ep_pg_replication_write_lag_seconds`, `ep_pg_replication_streaming`,
  `ep_pg_replica_conflicts_{snapshot,lock,bufferpin}`, `ep_pg_replica_in_recovery`, `ep_pg_heartbeat_age_seconds`
  (postgres_exporter custom queries), `ep_pg_replica_observed_lag_seconds`, `ep_pg_read_route_total` (admin-api),
  `pg_replication_slots_pg_wal_lsn_diff`, `pg_stat_user_tables_n_dead_tup` (built-in collectors).
- node_exporter: `node_cpu_seconds_total`, `node_disk_written_bytes_total`.
- Measured by `run.sh` itself, not by Prometheus: the lag in bytes and `replay_lag` every 0.5 s from
  `pg_stat_replication` on the primary (`runs/<testid>/lag.tsv`), WAL bytes per burst (`pg_current_wal_lsn()` before
  and after), the snapshot conflict counter, the replica query's outcome, `VACUUM VERBOSE`'s removed / not yet
  removable rows, the promote phases printed by `pg-failover.sh`, the FENCED check and the `pg_rewind` output.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Replica lag (seconds, heartbeat) | how far behind the replica is in time, and what admin-api's router sees |
| 1 | Replica lag (bytes of WAL not replayed) | the same in bytes; drains to 0 after the burst |
| 1 | S3 driver outcomes per second | stale reads, errors and skipped writes per run |
| 1 | Failover writer: latency max and p99 | the write outage as a latency spike |
| 1 | Which node is primary | the role flip and the failback; never two primaries |
| 2 | Replica queries cancelled by replay | snapshot conflicts in the conflict part |
| 2 | Replay and write lag | WAL arrives in time but replay is late, or not |
| 2 | admin-api read routing | eventual reads to the replica, or back to the primary because of lag |
| 2 | Dead rows in s3_burst | hot_standby_feedback holding back VACUUM |
| 2 | Replication slot: WAL retained | WAL kept for a standby that is behind or down |
| 3 | CPU busy: Postgres vs load cpus | primary and replica share the same cpus |
| 3 | Disk write throughput | WAL written twice on one disk |
| 4 | Heartbeat writer alive, standbys streaming, exporters up | whether the numbers of a run can be trusted |

## 5. Run it

From `loadtests/k6/stage-6/S3/`.

(a) Dry run: `DRY_RUN=1 ./run.sh`

(b) Plumbing trial (no failover, never quoted):

```bash
PARTS=ryw REPEATS=1 RYW_S=10 RESULTS_NAME=s3-trial ./run.sh
```

(c) The full experiment:

```bash
./run.sh
```

(d) One part with other settings: `PARTS=lag BURST_CLIENTS="16 64" ./run.sh`, `PARTS=conflict LONG_S=60 ./run.sh`,
`PARTS=failover CRASH_DETECT_S=10 ./run.sh`.

Watch during a run:

```bash
make pg-failover-status
```

```bash
docker exec ep-postgres-replica sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT * FROM pg_stat_database_conflicts WHERE datname = current_database()"'
```

Results in `results/<RESULTS_NAME>/`: one `summary-<part>.tsv` per part (`summary-ryw-raw.tsv` and
`summary-ryw-api.tsv` are separate, their columns differ; `python3 ../../analyze.py table --all <file>`), `runs.tsv`
(start/end epochs), `env.txt`, `driver.log`, and `runs/<testid>/` (lag samples, pgbench output, replica query output,
VACUUM VERBOSE, promote / rebuild / failback logs) next to `runs/<testid>.json`.

## 6. What this script changes on my machine

- Creates the tables `s3_burst` and `s3_probe` in the dev database (`eventpulse`) and drops them at the end.
- Creates tenants `s3_t1`, `s3_t2`, ... through admin-api until one lands on the core shard `s1` (they stay, like
  any tenant; the limits of that tenant are rewritten many times).
- Recreates `ep-postgres-replica` with other values of `hot_standby_feedback` / `max_standby_streaming_delay` in the
  conflict part, and puts it back to the compose defaults (off, 30 s) at the end, also on Ctrl+C.
- **Fails the core database over** 6 times (`pg-failover.sh promote`, 3 of them after a `docker kill`), rebuilds the
  old primary with `pg_rewind` each time and fails back, so `ep-postgres` is the primary again after every failover
  run. Every switch is a write outage of about a second for every service; the pg-directory epoch goes up by 2 per
  run. If a rebuild or failback fails the script stops and says so: `make pg-failover-status` and
  `docs/runbooks/failover.md`.
- Writes `ep_s3_driver.prom` into `infra/compose/textfile/` (removed at the end).
- No sudo, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S3 - Replica lag and failover.json` (Dashboards -> New ->
Import, pick the Prometheus datasource). Set the time range from `runs.tsv`. Read row 4 first (heartbeat alive,
standby streaming outside the failover runs, exporters up), then row 1 (how far behind, how stale, how long without
writes), then row 2 (why: replay vs conflicts vs routing). The exact numbers per run are in the `summary-*.tsv` files.
