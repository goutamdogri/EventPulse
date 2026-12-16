# S2 Transaction pooling pitfalls

Why this experiment and what I expect: see `notebook/stage-6/experiments/S2/Explanation.md`

S2 does not use k6 or `runner.sh`. The patterns under test (named prepared statements, session `SET`, advisory
locks, a transaction left open) live in the Postgres protocol, so the load is a Node driver, `driver.mjs`, built on
node-postgres (`pg`, the library every EventPulse service uses, resolved from `packages/pg`). The shared
`loadtests/k6/analyze.py` turns every driver result into one summary row (`jsonrow` subcommand, added for S2).

## 1. Run the server

No EventPulse service runs. `run.sh` uses S1's experiment-only containers (compose profile `s1`) and starts/stops
them itself:

| Container | What | Port (host) | CPUs |
| --- | --- | --- | --- |
| `ep-pg-s1` | `postgres:15`, database `s1` | 5437 | cpuset `1,7,2,8`, quota 2 |
| `ep-pgbouncer-s1` | PgBouncer 1.26.1, recreated before every run with that run's settings. Entries: `s1` (transaction mode, `pool_size`) and `s1_session` (session mode, **ADDED BY S2**) | 6433 | cpuset `0,6`, quota 1 |
| `ep-pgbouncer-exporter-s1` | Prometheus job `pgbouncer-s1` | 9128 | `5,11` |

The driver runs on the host, `taskset -c 3,9,4,10` (`DRIVER_CPUS`), and connects to the container IPs (no docker-proxy).
The driver's observer connection (pg_locks, pg_stat_activity) always goes directly to Postgres.

Before the first run:

```bash
pnpm install                       # node-postgres for packages/pg, if not done
docker compose -f infra/compose/docker-compose.yml up -d --no-deps prom-server node-exporter grafana
curl -X POST localhost:9090/-/reload   # only if the pgbouncer-s1 job (added by S1) is not loaded yet
```

## 2. Run configuration

Four cases, each with its variants; every repeat runs the variants of a case in a rotated order.

| Case | Variants (mode, PgBouncer settings) | Load | Per run |
| --- | --- | --- | --- |
| `prepared` | `tx-mp200` (transaction, max_prepared_statements 200), `tx-mp0` (transaction, 0), `session`, `direct` | 8 clients, closed loop, named statement `ep_probe` (4 clients `SELECT $1::int + 1`, 4 clients `SELECT $1::int * 2`) | 20 s |
| `set` | `tx` (server_reset_query_always 0), `tx-reset-always` (1), `session`, `direct` | 8 clients: 4 run `SET ep.owner = 'c<k>'` once (client 0 also `SET statement_timeout = '25ms'`), all loop on `SELECT current_setting('ep.owner', true), pg_sleep(0.03)` | 20 s |
| `advisory` | `tx-session-lock` (transaction, `pg_try_advisory_lock`/`pg_advisory_unlock`), `tx-xact-lock` (transaction, `pg_try_advisory_xact_lock` in a transaction), `session-mode` (session lock, session pool), `direct` | 6 workers competing for one key, leader holds it 50 ms | 20 s |
| `idle_tx` | `stuck0`, `stuck2-off`, `stuck5-off` (idle_transaction_timeout off), `stuck2-t10`, `stuck5-t10` (10 s) - all transaction mode, pool 5 | 20 normal clients x 20 `SELECT 1`/s (open loop, 400/s) + 0/2/5 clients that `BEGIN; SELECT 1;` and stay idle from 10 s to 50 s | 60 s |

Transaction pool 2 for prepared/set/advisory (8 clients share 2 server connections), session pool 10, PgBouncer
`query_wait_timeout` 15 s in every run. 3 repeats, 51 runs, about 39 minutes.

| Knob | Default | What |
| --- | --- | --- |
| `CASES` | `prepared set advisory idle_tx` | which cases run |
| `REPEATS` | `3` | repeats per variant |
| `DURATION` / `IDLE_DURATION` | `20` / `60` | seconds per run |
| `CLIENTS` / `WORKERS` | `8` / `6` | prepared+set clients / advisory workers |
| `POOL` / `SESSION_POOL` / `IDLE_POOL` | `2` / `10` / `5` | PgBouncer pool sizes |
| `NORMAL_CLIENTS` / `NORMAL_RATE` | `20` / `20` | idle_tx well-behaved load |
| `STUCK_AT` / `STUCK_HOLD` | `10` / `40` | idle_tx: when the stuck clients start, how long they stay idle |
| `QUERY_WAIT_TIMEOUT` | `15` | PgBouncer query_wait_timeout (s) |
| `GAP` | `3` | seconds between PgBouncer restart and the driver |
| `DRIVER_CPUS` | `3,9,4,10` | driver pinning |
| `KEEP_STACK` | `0` | 1 = leave the s1 containers running |

PgBouncer settings S2 passes (compose variables of `pgbouncer-s1`, **ADDED BY S2**, defaults = S1's config):
`S1_SESSION_POOL_SIZE` (5), `S1_MAX_PREPARED_STATEMENTS` (200), `S1_SERVER_RESET_QUERY_ALWAYS` (0),
`S1_IDLE_TRANSACTION_TIMEOUT` (30), `S1_QUERY_WAIT_TIMEOUT` (120).

## 3. Instrumentation needed

- **ADDED BY S2**, written by `driver.mjs` to `infra/compose/textfile/ep_s2_driver.prom` (labels `case, variant, mode, testid`):
  `ep_s2_ops_total{outcome}` (counter: ok, wrong_result, err_<SQLSTATE>, setter_ok/lost/foreign, reader_ok/foreign,
  cancel_self/leaked, acquired, not_acquired, overlap, unlock_ok/false, stuck_*, reconnect, skipped),
  `ep_s2_leaders`, `ep_s2_advisory_locks` (advisory), `ep_s2_normal_p99_ms`, `ep_s2_normal_ok_per_s`,
  `ep_s2_idle_in_tx` (idle_tx). The file is removed after every run.
- pgbouncer-exporter, job `pgbouncer-s1` (S1): `pgbouncer_pools_client_waiting_connections`,
  `pgbouncer_pools_server_active_connections`, `pgbouncer_pools_server_idle_connections`,
  `pgbouncer_pools_client_maxwait_seconds`, `pgbouncer_stats_totals_client_parses_total`,
  `pgbouncer_stats_totals_server_parses_total`, `up`.
- `infra/scripts/pg-activity-exporter.sh` (S1): `ep_pg_activity_backends{state}`, `ep_pg_activity_active_waits`,
  `ep_pg_activity_max_connections`.
- node_exporter: `node_cpu_seconds_total`.
- Also **ADDED BY S2**: the `s1_session` entry and the five `@@...@@` settings in
  `infra/compose/pgbouncer/s1/pgbouncer-s1.ini` (+ `entrypoint.sh`, compose environment), and `analyze.py jsonrow` /
  `table --all`.

## 4. Grafana panels

Dashboard: `infra/observability/dashboards/stage-6/S2 - Transaction pooling pitfalls.json` (from `dashboard.spec.json`).
`[w]` = `$__rate_interval`; `pgb` = `job="pgbouncer-s1"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Broken outcomes per second | `sum by (testid, outcome) (rate(ep_s2_ops_total{outcome!~"<healthy>"}[w]))` | errors, wrong results, leaks, overlaps |
| 1.2 | Healthy operations per second | `sum by (testid, outcome) (rate(ep_s2_ops_total{outcome=~"ok\|setter_ok\|..."}[w]))` | the driver did work |
| 1.3 | idle_tx p99 | `max by (testid) (ep_s2_normal_p99_ms)` | latency of well-behaved clients |
| 1.4 | idle_tx answered/s | `max by (testid) (ep_s2_normal_ok_per_s)` | starvation = 0/s |
| 2.1 | Leaders and locks | `ep_s2_leaders`, `ep_s2_advisory_locks` | two leaders, leaked locks |
| 2.2 | Parses client vs server | `rate(pgbouncer_stats_totals_client_parses_total{pgb}[w])`, `..._server_parses_total` | PgBouncer's statement tracking |
| 2.3 | Idle in transaction | `sum(ep_pg_activity_backends{state=~"idle in transaction.*"})`, `ep_s2_idle_in_tx` | pinned server connections |
| 2.4 | Clients waiting vs servers | `pgbouncer_pools_client_waiting_connections{pgb}`, `..._server_active_...`, `..._server_idle_...` by database | pool starvation |
| 2.5 | Longest client wait | `max by (database) (pgbouncer_pools_client_maxwait_seconds{pgb})` | how close to query_wait_timeout |
| 3.1 | Backends by state | `sum by (state) (ep_pg_activity_backends{db="s1"})` | server connections |
| 3.2 | Active backends by wait | `sum by (wait_type) (ep_pg_activity_active_waits{db="s1"})` | Lock waits (none expected) |
| 3.3 | CPU busy per group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | headroom |
| 4.1 | Reconnects and skipped | `increase(ep_s2_ops_total{outcome=~"reconnect\|skipped"}[w])` | where PgBouncer closed clients |
| 4.2 | Exporter up | `up{job="pgbouncer-s1"}` | PgBouncer columns present |
| 4.3 | Connections vs max | `sum(ep_pg_activity_backends{db="s1"})`, `ep_pg_activity_max_connections` | headroom |

Verify in Grafana Explore during a run:

```promql
count by (case, variant) (ep_s2_ops_total)
count by (database) (pgbouncer_pools_server_active_connections{job="pgbouncer-s1"})
```

## 5. Run it

From `loadtests/k6/stage-6/S2/`.

(a) Dry run: `DRY_RUN=1 ./run.sh`

(b) Plumbing trial (4 advisory runs, never quoted):

```bash
CASES=advisory REPEATS=1 RESULTS_NAME=s2-trial ./run.sh
```

(c) The full experiment:

```bash
./run.sh
```

(d) One case by hand, after `KEEP_STACK=1 ./run.sh` (PgBouncer keeps the settings of the last run):

```bash
set -a; . ../../../../infra/compose/.env; set +a; export PGUSER=$POSTGRES_USER PGPASSWORD=$POSTGRES_PASSWORD
ip() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }
PG_HOST=$(ip ep-pg-s1) PGB_HOST=$(ip ep-pgbouncer-s1) node driver.mjs --case set --variant manual --mode transaction --duration 10
```

(e) Other settings: `POOL=4 CASES=set ./run.sh`, `STUCK_HOLD=20 CASES=idle_tx ./run.sh`.

Watch during a run:

```bash
psql -h localhost -p 6433 -U "$POSTGRES_USER" pgbouncer -c 'SHOW POOLS'
psql -h localhost -p 5437 -U "$POSTGRES_USER" s1 -c "SELECT pid, state, application_name FROM pg_stat_activity WHERE datname = 's1'"
```

Results in `results/<RESULTS_NAME>/`: one `summary-<case>.tsv` per case (their columns differ;
`python3 ../../analyze.py table --all results/<name>/summary-advisory.tsv`), `runs.tsv` (start/end epochs), `env.txt`,
`driver.log` (one line per run), `exporters.log`, and `runs/<testid>.json` (the driver's raw result).

## 6. What this script changes on my machine

- Starts `ep-pg-s1`, `ep-pgbouncer-s1`, `ep-pgbouncer-exporter-s1` (docker compose, profile `s1`) and stops them at the
  end, also on Ctrl+C, unless `KEEP_STACK=1` (stopped, not removed; volume `eventpulse-s1-pg-data` stays).
- Recreates `ep-pgbouncer-s1` before every run with that run's settings.
- Takes advisory lock key 4242 in database `s1` (released at the latest when PgBouncer is recreated); creates no tables.
- Writes `ep_s2_driver.prom` and `ep_pg_activity_s1.prom` into `infra/compose/textfile/` (removed at the end).
- No sudo, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S2 - Transaction pooling pitfalls.json` (Dashboards -> New ->
Import, pick the Prometheus datasource). Set the time range from `runs.tsv`. Read row 4 (exporter up, reconnects
only where expected), then row 1 (which runs broke and how), then row 2 (the mechanism: locks left behind, parses,
connections pinned idle in transaction, waiting clients). The exact counts per run are in the `summary-<case>.tsv` files.
