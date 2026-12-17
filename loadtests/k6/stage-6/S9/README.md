# S9 Add and remove a shard

Why this experiment and what I expect: see `notebook/stage-6/experiments/S9/Explanation.md`

S9 changes the shard topology under load with the rebalance orchestrator: the rebalancer inside
`services/tenant-migrator`, which moves tenants in batches as individual migrations. Each run is one full measured
rebalance by `tools/rebalance-report`:
1. Start admin-api, ingest-api and tenant-migrator.
2. Seed 80 tenants over s1..s3 through the admin API. Their sizes follow Zipf: the biggest tenant has 20,000 alert
   transitions.
3. Run ingest events (300/s) and admin config writes (50/s) the whole time.
4. Phases, each hold 30 s: baseline → add-shard s4 → steady → drain-shard s4 → after. Add-shard moves the tenants the
   ring now gives to s4; drain-shard moves them back.
5. Check that every tenant's rows are on exactly the shard the directory names.

The drain is interrupted when a third of its tenants have moved; the variant decides how. `run.sh` turns each
report's JSON into one summary row.

## 1. Run the server

`make up` (the shards, pg-directory with s4 as `spare`, Kafka, Schema Registry, Prometheus). Then stop the
ingest-api, admin-api and tenant-migrator that `make up` started: ports :8000, :8020 and :8100 must be free, because
each run starts its own (`run.sh` refuses to start otherwise). No rebalance plan may be open in the directory
(`shard-migrator rebalance show`).

`run.sh` builds those services and the tool's packages first. The tool and the processes it starts run pinned to
cpus 3,9,4,10. The migrator settings (`MIGRATION_SAFETY_PERIOD_MS=5000`, `REBALANCE_TICK_MS=500`, guard rails at
their defaults) are the tool's; `REBALANCE_GUARDS` from my shell is passed through when set.

## 2. Run configuration

| Variant | Batches | What happens to the drain after 1/3 of its tenants moved |
| --- | --- | --- |
| `none` | 5 tenants, 2 moving at once | nothing (the reference) |
| `fast` | 10 tenants, 4 moving at once | nothing: is it faster, and what does it cost the writes? |
| `kill` | 5 / 2 | SIGKILL the migrator, restart it 3 s later; no resume command, the plan continues by itself |
| `pause` | 5 / 2 | operator `pause` for 3 s, then `resume` |
| `abort` | 5 / 2 | `abort` the plan: moves past their flip stay, the others roll back; placement checked; a second drain plan moves the rest |

5 variants × 3 repeats, with the order rotated: 15 runs, about 65 min. Knobs: `VARIANTS`, `REPEATS`, `TENANTS`,
`PHASE_S`, `INGEST_RPS`, `ADMIN_RPS`, `MAX_ROWS`, `INTERRUPT_AT`, `DOWN_S`.

The S9 options of `tools/rebalance-report` are additive; without them the tool behaves as before (kill at 1/3,
report into `docs/`):
- `--interrupt kill|pause|abort|none`, `--interrupt-at`, `--down-s`;
- `--out-json` and `--out-md`;
- `--max-rows`;
- the placement check, written as `placement_check` in the JSON.

## 3. Instrumentation needed

All of these already exist (step 9 and earlier). S9 adds no service metrics.
- **tenant-migrator** (job `eventpulse-tenant-migrator`):
  - `ep_rebalance_tenants{plan,state}`
  - `ep_rebalance_paused{plan,reason}`
  - `ep_rebalance_duration_seconds{scope}`
  - `ep_migration_state`
  - `ep_migration_rows_copied_total`
  - `ep_migration_freeze_seconds`
  - `ep_migration_verify_total`
  - `ep_migration_cutover_total`
  - `ep_migration_handler_errors_total`
- **admin-api**:
  - `ep_admin_write_duration_seconds{kind}`
  - `ep_admin_config_puts_total{result}`
  - `ep_fenced_writes_total{shard,reason}`
  - `ep_shard_route_total{shard,kind}`
- **ingest-api**: `http_requests_total`.
- Postgres `pg_stat_database_xact_commit`, node_exporter `node_cpu_seconds_total`.
- **The report JSON per run** (client-side latencies and errors per phase from the tool's own load generator, and
  per plan from the directory):
  - tenants planned and moved, and the fraction against the ring's 1/(N+1);
  - rows and bytes moved;
  - plan duration, per-tenant duration, freeze;
  - verify retries and cutover back-offs;
  - the interruption: moved / moving / queued at the interruption, down time, next move after restart, time to DONE;
  - the placement check.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Plan progress | batches moving, and the gap an interruption leaves |
| 1 | Admin write p99, config writes by result | what users of the moving tenants feel |
| 1 | Fenced writes, routings per shard | freezes and redirects, and s4 taking its share |
| 1 | Plan paused | operator pause vs a guard rail |
| 2 | Migrations by state, rows/s, freeze, plan durations, verify / cutover, handler errors | the moves themselves |
| 3 | CPU, Postgres transactions | resource side |
| 4 | Services up, ingest by status | validity: only kill takes the migrator down; load stays flat |

## 5. Run it

```bash
cd loadtests/k6/stage-6/S9
DRY_RUN=1 ./run.sh                                                                                 # the plan
VARIANTS="kill" REPEATS=1 TENANTS=30 PHASE_S=15 MAX_ROWS=3000 RESULTS_NAME=s9-trial ./run.sh       # trial, ~3 min
./run.sh                                                                                           # ~65 min
```

Results go to `results/<RESULTS_NAME>/`:
- `runs.tsv`: test id, variant, start and end epoch, verdict.
- `env.txt`.
- `summary.tsv`: one row per run.
- `runs/`: each run's report JSON and Markdown, the tool's log, and the flattened row.

The verdict is `ok`, `PLACEMENT_MISMATCH` (a tenant not on exactly its directory shard), `TOOL_FAILED` or
`NO_REPORT`. The services' logs are in `.run/rebalance-report/`.

## 6. What this script changes on my machine

- Rebuilds the `dist/` of ingest-api, admin-api, tenant-migrator and their packages (git-ignored).
- Per run, creates 80 tenants `rbm_<run>_*` through admin-api with API keys and rows on s1..s3. It also creates two
  or three rebalance plans and their migrations in the directory, and moves tenants to s4 and back. At the end it
  deletes the tenants (every shard, the directory, the key index) and sets s4 back to `spare`. The plans and
  migrations stay as history.
- Writes ingest events to the dev events topic.
- No sudo, no containers, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S9 - Add and remove a shard.json` (Dashboards -> New ->
Import, then pick the Prometheus datasource). Zoom to one run with `runs.tsv`. The tool's log has the phase changes
with times. Each run's Markdown report has the per-phase table.
