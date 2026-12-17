# S13 Fan-out tail latency

Why this experiment and what I expect: see `notebook/stage-6/experiments/S13/Explanation.md`

`driver.mjs` runs the real `ShardRouter.scatter` (`packages/shard-router`), the code admin-api uses for cross-shard
listings, in a closed loop: 8 scatters at a time for 20 s after a 3 s warm-up.
- The router gets a stub directory whose map holds exactly N shards (N = 1..4), so the real directory is never
  touched.
- The shards are the first N of s2, s3, s4, s1. Each is reached through its Toxiproxy proxy (pg-shard-2..4 on
  :15442-15444, the core Postgres on :15434), so a shard can be slowed at the network.
- s2 is the slow shard.
- Every scatter runs one query on every shard:
  `SELECT pg_sleep(CASE WHEN random() < p THEN 0.05 ELSE 0 END), count(*) FROM tenants`.

| Scenario | What is slow |
| --- | --- |
| `baseline` | nothing (p = 0, no toxic): the fan-out cost alone |
| `tail` | every shard, rarely: p = 0.5 % of shard queries take +50 ms |
| `slow` | s2: Toxiproxy latency +100 ms on every response |
| `timeout-partial` | s2: +150 ± 100 ms; per-shard timeout 200 ms; mode `partial` |
| `timeout-strict` | the same; mode `all-or-error` |

## 1. Run the server

`make up`, then `make test-infra-up && make toxiproxy`: the Toxiproxy container with its proxies `pg`,
`pg-shard-2`, `pg-shard-3` and `pg-shard-4`.
- `run.sh` checks that the four proxies exist, are enabled and carry no toxics.
- The shards are reached directly through Toxiproxy (not through PgBouncer), with the credentials from
  `infra/compose/.env`.

## 2. Run configuration

- 5 scenarios × 4 shard counts = 20 cells; 3 repeats, the order rotated: 60 runs, about 30 min.
- Each run: 3 s warm-up, then 20 s measured, with 8 scatters in flight.
- The driver is pinned to cpus 3,9,4,10.

Knobs: `REPEATS`, `SCENARIOS`, `SHARD_COUNTS`, `CONCURRENCY`, `DURATION_S`, `WARM_S`, `TAIL_P`, `TAIL_MS`,
`SLOW_MS`, `TIMEOUT_LAT_MS`, `TIMEOUT_JITTER_MS`, `TIMEOUT_MS`, `SHARD_ORDER`, `TOXI_URL`, `DRIVER_CPUS`.

## 3. Instrumentation needed

- **Already there** (`packages/shard-router`): `ep_scatter_shard_duration_seconds{shard,result}`,
  `ep_scatter_gather_duration_seconds{mode}` (histograms, buckets 1 ms .. 5 s) and `ep_scatter_partial_total{mode}`.
  node_exporter gives `node_cpu_seconds_total`.
- **ADDED BY S13**: `driver.mjs` writes `infra/compose/textfile/ep_s13.prom` (job `node`, removed at the end). It
  holds the router's metrics above, `ep_s13_gathers_total{result}` and `ep_s13_run_active{scenario,shards}`.
- The percentiles in `summary.tsv` come from the driver's own timings of every gather. The router reports
  per-shard times in whole milliseconds. The Prometheus histograms are for the panels.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Gather p50 / p99, per-shard p99 | the gather follows the worst shard |
| 1 | Gathers by result, partial gathers, shard parts by result | partial results and timeouts |
| 2 | Mean shard and gather latency | the same, as means |
| 3 | CPU | the driver must not be the bottleneck |
| 4 | Shard errors (not timeouts) | must stay 0 |

## 5. Run it

```bash
cd loadtests/k6/stage-6/S13
DRY_RUN=1 ./run.sh                                                                  # the plan
SCENARIOS="tail slow" SHARD_COUNTS="1 4" REPEATS=1 RESULTS_NAME=s13-trial ./run.sh  # trial, about 2 min
./run.sh                                                                            # the experiment, about 30 min
```

Results go to `results/<RESULTS_NAME>/`:
- `runs.tsv`;
- `env.txt`;
- `summary.tsv`: one row per run, with gather p50 / p95 / p99 / p99.9 / max, partial and error fractions, the slow
  fraction vs the expected 1 - (1 - p)^N, and the p99 of each shard and of the worst one;
- `runs/`: each run's JSON and log.

## 6. What this script changes on my machine

- Adds a Toxiproxy toxic `s13_latency` on the `pg-shard-2` proxy during the slow and timeout runs. It is removed
  after each run and on exit.
- Read-only queries on the shards (`count(*)` of `tenants` and `pg_sleep`); no rows are written.
- Builds `@eventpulse/shard-router` (git-ignored `dist/`).
- Writes `infra/compose/textfile/ep_s13.prom` (removed at the end).
- No sudo, no docker commands.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S13 - Fan-out tail latency.json` (Dashboards -> New ->
Import, then pick the Prometheus datasource). Zoom to a run with `runs.tsv`; the measured part starts 3 s in. The
numbers to quote are in `summary.tsv` (`python3 ../../analyze.py table --all results/<name>/summary.tsv`).
