# S1 Connection storm: direct vs PgBouncer

Why this experiment and what I expect: see `notebook/stage-6/experiments/S1/Explanation.md`

S1 does not use k6 or `runner.sh`. The variable is the number of **database** connections, and k6 cannot speak the
Postgres protocol; going through `ingest-api` would put Node and its own pool in front of what I want to see. So the
load comes from `pgbench` (Postgres' own benchmark tool), and the shared `loadtests/k6/analyze.py` turns every
pgbench run into one row of `summary.tsv` (its `pgbench` subcommand, added for S1).

## 1. Run the server

There is no EventPulse service in this experiment. `run.sh` starts and stops two containers of its own, in the
compose profile `s1` (`infra/compose/docker-compose.runtime.yml`), so the core database, its replica and the real
PgBouncer are never touched:

| Container | What | Port (host) | CPUs |
| --- | --- | --- | --- |
| `ep-pg-s1` | `postgres:15`, database `s1`, `max_connections=1100`, `shared_buffers=128MB`, 3 GB memory limit (`S1_PG_MEM`) | 5437 | cpuset `1,7,2,8`, quota 2 cpus (same as `ep-postgres`) |
| `ep-pgbouncer-s1` | PgBouncer 1.26.1, transaction mode, `pool_size=$S1_POOL_SIZE` (recreated per run), `max_client_conn=2000`, `reserve_pool_size=0` | 6433 | cpuset `0,6`, quota 1 cpu |
| `ep-pgbouncer-exporter-s1` | pgbouncer-exporter for `ep-pgbouncer-s1`, Prometheus job `pgbouncer-s1` | 9128 | monitoring cpus `5,11` |

pgbench runs on the host, pinned with `taskset -c 3,9,4,10` (`PGBENCH_CPUS`), 4 threads. It connects to the
**container IPs** (not `localhost:5437` / `:6433`), so docker-proxy is not in the path.

CPU plan (12 logical CPUs, SMT pairs 0/6 1/7 2/8 3/9 4/10 5/11): Postgres 1,7,2,8 - PgBouncer 0,6 - pgbench 3,9,4,10 -
monitoring 5,11.

Before the first run:

```bash
# monitoring only (Prometheus, node_exporter, Grafana). --no-deps: without the runtime stack they normally sit next to
docker compose -f infra/compose/docker-compose.yml up -d --no-deps prom-server node-exporter grafana
# Prometheus must read the new scrape job pgbouncer-s1 (prometheus-config.yml changed in S1)
curl -X POST localhost:9090/-/reload
```

For clean numbers nothing else should run on cpus 1,7,2,8. `run.sh` warns if the runtime stack's Postgres, Redis or
PgBouncer containers are up; stop them first (`make down` stops the services, `make infra-down` the containers).

Values recorded in `env.txt`: Postgres version and settings, the cpusets and limits of both containers, pgbench
version, the open-files limit, `kernel.sched_autogroup_enabled`, `net.core.somaxconn`.

## 2. Run configuration

Three parts, run in this order inside every repeat; the cases of a part rotate between repeats:

| Part | Cases | Per run | Runs (3 repeats) |
| --- | --- | --- | --- |
| `matrix` | mode {direct, pgbouncer} x clients {50, 200, 1000}, pool 20, modes alternate | 60 s | 18 |
| `pool` | pgbouncer, 1000 clients, pool {5, 10, 40, 100} (pool 20 comes from the matrix) | 60 s | 12 |
| `churn` | mode {direct, pgbouncer}, 200 clients, a new connection per transaction (`pgbench -C`), pool 20 | 30 s | 6 |

36 runs, about 48 minutes. The first 10 s of every run (after all connections are open) are dropped from every
number. Before every run: PgBouncer is recreated (with the run's pool size, also before direct runs, so it holds no
server connections), `s1_events` is truncated, and a `CHECKPOINT` runs.

Workload (`write.sql`, default): one ingest-like `INSERT ... ON CONFLICT DO NOTHING` per transaction, closed loop (every
client sends its next transaction as soon as the previous one returns). `read.sql` (one primary-key `SELECT`) is an
option, not part of the default run.

| Knob | Default | What |
| --- | --- | --- |
| `PARTS` | `matrix pool churn` | which parts run |
| `MODES` | `direct pgbouncer` | matrix and churn modes |
| `CLIENTS` | `50 200 1000` | matrix client counts |
| `MATRIX_POOL` | `20` | PgBouncer pool size in matrix and churn |
| `POOLS` | `5 10 40 100` | pool part pool sizes |
| `POOL_CLIENTS` | `1000` | pool part clients |
| `CHURN_CLIENTS` | `200` | churn part clients |
| `REPEATS` | `3` | repeats of every case |
| `DURATION` / `CHURN_DURATION` | `60` / `30` | seconds per run |
| `WARM_S` | `10` | seconds dropped at the start of every run |
| `GAP` | `5` | seconds between reset and pgbench |
| `WORKLOAD` | `write` | `write` or `read` |
| `PGBENCH_CPUS` / `PGBENCH_THREADS` | `3,9,4,10` / `4` | pgbench pinning and threads |
| `SAMPLING_RATE` | `0.1` | share of transactions in the per-transaction log (percentiles) |
| `KEEP_STACK` | `0` | 1 = leave the s1 containers running at the end |
| `S1_PG_MEM`, `S1_MAX_CONNECTIONS` | `3g`, `1100` | compose variables of `pg-s1` (set them in the shell or `infra/compose/.env`) |

## 3. Instrumentation needed

node_exporter (job `node`, textfile collector `infra/compose/textfile/`):

- `node_cpu_seconds_total` (busy share per pinned group), `node_context_switches_total` (whole host)
- `ep_pg_container_cpu_seconds_total{mode,container}`, `ep_pg_container_cpu_throttled_seconds_total`,
  `ep_pg_container_memory_bytes`, `ep_pg_container_disk_bytes_total{direction}` - `infra/scripts/pg-container-exporter.sh`
  (B1). **ADDED BY S1** in the same script, all optional and off by default: `OUT_NAME`, `LABEL_CONTAINER=1`
  (the `container` label), `CTX_SWITCHES=1` -> `ep_pg_container_ctx_switches_total{kind=voluntary|involuntary}` and
  `ep_pg_container_processes`, `MEMORY_ANON=1` -> `ep_pg_container_memory_anon_bytes`. run.sh runs one copy for
  `ep-pg-s1` (all options) and one for `ep-pgbouncer-s1` (restarted after every PgBouncer restart).
- **ADDED BY S1**, `infra/scripts/pg-activity-exporter.sh`: `ep_pg_activity_backends{db,state}`,
  `ep_pg_activity_active_waits{db,wait_type,wait_event}`, `ep_pg_activity_xact_total{db,result}`,
  `ep_pg_activity_max_connections{db}` (pg_stat_activity / pg_stat_database once a second, one psql connection each time).
- **ADDED BY S1**, written by `run.sh` from pgbench's `-P 1` lines: `ep_s1_pgbench_tps`, `ep_s1_pgbench_latency_avg_ms`,
  `ep_s1_pgbench_failed`, labels `part, mode, clients, pool, testid`. The file is removed between runs.

pgbouncer-exporter (**job `pgbouncer-s1` ADDED BY S1**: service `pgbouncer-exporter-s1` in
`infra/compose/docker-compose.monitoring.yml`, scrape job in `infra/compose/prometheus-config.yml`):
`pgbouncer_pools_client_waiting_connections`, `pgbouncer_pools_client_active_connections`,
`pgbouncer_pools_server_active_connections`, `pgbouncer_pools_server_idle_connections`,
`pgbouncer_pools_client_maxwait_seconds`.

Also **ADDED BY S1**: the `pg-s1` and `pgbouncer-s1` services (profile `s1`), `infra/compose/pgbouncer/s1/`
(config template and entrypoint), and `analyze.py pgbench` (one pgbench run -> one summary row; `table` knows the
pgbench layout).

No prom-client or k6 metrics are used.

## 4. Grafana panels

Dashboard: `infra/observability/dashboards/stage-6/S1 - Connection storm.json` (from `dashboard.spec.json`). Job filters
omitted below; `[w]` = `$__rate_interval`; `pg` = `container="ep-pg-s1"`, `pgb` = `container="ep-pgbouncer-s1"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | pgbench throughput | `max by (testid) (ep_s1_pgbench_tps)` | tps per run, client side |
| 1.2 | Commits per second | `sum by (result) (rate(ep_pg_activity_xact_total{db="s1"}[w]))` | the same, server side |
| 1.3 | pgbench average latency | `max by (testid) (ep_s1_pgbench_latency_avg_ms)` | per-second average (percentiles: summary.tsv) |
| 2.1 | Backends by state | `sum by (state) (ep_pg_activity_backends{db="s1"})` | connections Postgres holds |
| 2.2 | Active backends by wait | `sum by (wait_type) (ep_pg_activity_active_waits{db="s1"})` | CPU vs IO vs LWLock vs Lock |
| 2.3 | Top wait events | `topk(6, ep_pg_activity_active_waits{wait_type!="CPU"})` | which waits |
| 2.4 | PgBouncer clients vs servers | `pgbouncer_pools_client_waiting_connections`, `..._client_active_...`, `..._server_active_...`, `..._server_idle_...` | the queue in PgBouncer |
| 2.5 | PgBouncer longest wait | `max(pgbouncer_pools_client_maxwait_seconds)` | oldest waiting client |
| 2.6 | Context switches per commit | `sum(rate(ep_pg_container_ctx_switches_total{pg}[w])) / sum(rate(ep_pg_activity_xact_total{result="commit"}[w]))` | scheduling cost per transaction |
| 3.1 | Postgres CPU | `sum by (mode) (rate(ep_pg_container_cpu_seconds_total{pg}[w]))` | user vs system cores |
| 3.2 | Postgres context switches | `sum by (kind) (rate(ep_pg_container_ctx_switches_total{pg}[w]))` | voluntary vs involuntary |
| 3.3 | Postgres memory and processes | `ep_pg_container_memory_anon_bytes{pg}`, `ep_pg_container_memory_bytes{pg}`, `ep_pg_container_processes{pg}` | private memory, processes |
| 3.4 | PgBouncer CPU | `sum(rate(ep_pg_container_cpu_seconds_total{pgb}[w]))` | is the single thread full |
| 4.1 | CPU busy per group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | generator headroom |
| 4.2 | pgbench failed | `max by (testid) (ep_s1_pgbench_failed)` | must be 0 |
| 4.3 | Connections vs max | `sum(ep_pg_activity_backends{db="s1"})`, `ep_pg_activity_max_connections` | headroom to 1100 |
| 4.4 | Throttling and disk writes | `rate(ep_pg_container_cpu_throttled_seconds_total{pg}[w])`, `rate(ep_pg_container_disk_bytes_total{pg,direction="write"}[w])` | quota pauses, checkpoint bursts |

Verify in Grafana Explore while a run is going:

```promql
count by (container) (ep_pg_container_ctx_switches_total)
count by (state) (ep_pg_activity_backends{db="s1"})
up{job="pgbouncer-s1"}
```

## 5. Run it

All commands from `loadtests/k6/stage-6/S1/`.

(a) Dry run (prints the plan and the order of every repeat, starts nothing):

```bash
DRY_RUN=1 ./run.sh
```

(b) Plumbing trial, 2 runs (direct and pgbouncer at 200 clients), never quoted as a result:

```bash
PARTS=matrix CLIENTS=200 REPEATS=1 RESULTS_NAME=s1-trial ./run.sh
```

(c) The full experiment:

```bash
./run.sh
```

(d) One case by hand (after `KEEP_STACK=1 ./run.sh` or `docker compose -f infra/compose/docker-compose.yml --profile s1 up -d --no-deps pg-s1 pgbouncer-s1`):

```bash
set -a; . ../../../../infra/compose/.env; set +a; export PGUSER=$POSTGRES_USER PGPASSWORD=$POSTGRES_PASSWORD
PGB=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' ep-pgbouncer-s1)
taskset -c 3,9,4,10 pgbench -n -h "$PGB" -p 6432 -c 1000 -j 4 -T 60 -P 1 -f write.sql s1
```

(e) Other pool sizes or the read workload: `PARTS=pool POOLS="2 4 8" ./run.sh`, `WORKLOAD=read ./run.sh`.

Watch during a run (another terminal):

```bash
docker stats --no-stream ep-pg-s1 ep-pgbouncer-s1
psql -h localhost -p 6433 -U "$POSTGRES_USER" pgbouncer -c 'SHOW POOLS'
```

Results: `results/<RESULTS_NAME>/` here: `summary.tsv` (one row per run; `python3 ../../analyze.py table results/<name>/summary.tsv`),
`runs.tsv` (testid, part, start/end epoch, status: zoom Grafana to these), `env.txt`, `exporters.log`, and per run
`runs/<testid>/` with `pgbench.out` (progress lines and report), `show-pools.txt` and the compressed per-transaction
logs `txlog.*.gz`.

## 6. What this script changes on my machine

- Starts `ep-pg-s1`, `ep-pgbouncer-s1`, `ep-pgbouncer-exporter-s1` (docker compose, profile `s1`) and stops them at the
  end, also on Ctrl+C (EXIT trap), unless `KEEP_STACK=1`. Containers are stopped, not removed; the data volume
  `eventpulse-s1-pg-data` stays (`docker volume rm eventpulse-s1-pg-data` removes it).
- Recreates `ep-pgbouncer-s1` before every run (`docker compose up -d --force-recreate`).
- Creates the tables `s1_events` and `s1_tenants` in database `s1` of `ep-pg-s1` and truncates `s1_events` before every run.
- Writes `ep_pg_container_s1.prom`, `ep_pg_container_pgbouncer_s1.prom`, `ep_pg_activity_s1.prom` and
  `ep_s1_pgbench.prom` into `infra/compose/textfile/` (git-ignored); the exporters remove theirs when they are stopped.
- Raises the **soft** open-files limit of its own shell (and pgbench) to 8192 or the hard limit. No sudo, no sysctl,
  nothing else on the host.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S1 - Connection storm.json` (Dashboards -> New -> Import,
pick the Prometheus datasource for `ds`). Set the time range to the experiment (start/end in `runs.tsv`). Read row 4
first (is every run valid: pgbench cpus under ~70 %, no failures, no checkpoint burst), then row 1 (throughput per
run), row 2 (where the clients wait), row 3 (what it cost Postgres). The exact numbers per run are in `summary.tsv`.
