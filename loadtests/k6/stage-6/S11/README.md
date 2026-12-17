# S11 Skewed tenant sizes and pinning

Why this experiment and what I expect: see `notebook/stage-6/experiments/S11/Explanation.md`

Each run places 120 fresh tenants on the Postgres shards through the real `ShardRouter.placeNewTenant` (override >
the hash ring over the active shards). Then `driver.mjs` sends 1500 transactions/s for 60 s, each one for a tenant
drawn from a Zipf distribution, through `ShardRouter.withTenantTx` (a one-row read on the tenant's shard). Each run
compares tenants per shard (key skew) with transactions per shard (load skew).
- **ring**: placement by the ring alone.
- **pinned**: before placing, the driver pins the heavy tenants (≥ 2 % of the load), heaviest first. Each goes to
  the least-loaded shard whenever that lowers the busiest shard's expected load, with at most 10 pins. The pins are
  real directory overrides (`DirectoryStore.setOverride`, the same table as admin `PUT /v1/admin/tenants/:id/override`).

## 1. Run the server

`make up`: Postgres core (shard s1), pg-shard-2/3 (s2, s3), pg-directory, PgBouncer on :6432, the schema registry
on :8081 (directory changes are published as `config.changed`, Avro), Prometheus, node_exporter with the textfile
directory.
- The directory must have at least 2 active shards (normally s1..s3; s4 spare).
- Nothing else is needed: no ingest-api, admin-api or tenant-migrator. The driver uses the directory and the shards
  directly, as the services do.

## 2. Run configuration

- Zipf exponent s = 0 (every tenant the same), 1.0 and 1.2, × variants ring and pinned: 6 cells.
- 3 repeats with the cell order rotated, so 18 runs, about 25 min.
- Each repeat uses new tenant names (`s11_r<rep>_NNN`), so a new ring placement. Ring and pinned share the names
  inside a repeat, so they start from the same ring positions.
- Each run: placement (a few seconds), 60 s of load, of which the last 45 s are measured, then everything removed.
- The driver is pinned to cpus 3,9,4,10.

Knobs: `REPEATS`, `ZIPFS`, `VARIANTS`, `TENANTS`, `RATE`, `RUN_S`, `MEASURE_FROM_S`, `INFLIGHT`, `HEAVY_SHARE`,
`PIN_MAX`, `DRIVER_CPUS`, `GAP`.

## 3. Instrumentation needed

- **Already there**:
  - router: `ep_shard_route_total{shard,kind}`, `ep_shard_tenants`, `ep_shard_tx_duration_seconds`
    (`packages/shard-router`);
  - Prometheus rules: `ep:shard_load:skew`, `ep:shard_tenants:skew` and the alerts `ShardLoadSkewHigh` and
    `ShardKeyBalancedLoadImbalanced`;
  - postgres-exporter: `pg_stat_database_xact_commit`, `pg_stat_database_numbackends`;
  - node_exporter: `node_cpu_seconds_total`.
- **ADDED BY S11**: `driver.mjs` writes `infra/compose/textfile/ep_s11.prom` (job `node`, removed at the end). It
  holds:
  - the router's own metrics above;
  - `ep_s11_tx_total{shard,result}`;
  - `ep_s11_tx_seconds{shard}` (a histogram);
  - `ep_s11_expected_load_share{shard}`;
  - `ep_s11_tenants{shard}`;
  - `ep_s11_pins`;
  - `ep_s11_run_active{variant,zipf}`.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Tenants per shard, transactions per shard | keys balanced, load not |
| 1 | Load skew vs key skew | the S11 signature, and what pinning does to it |
| 1 | Expected load share, p99 per shard, pins | which shard is hot and why; the cost on the hot shard |
| 2 | Commits and connections per shard database | the same from Postgres' side |
| 2 | Skew recording rules | what the alerts would see (5 m windows) |
| 2 | Router transaction duration | latency from inside the router |
| 3 | CPU | Postgres and driver cpus |
| 4 | Offered transactions and errors | validity |

## 5. Run it

```bash
cd loadtests/k6/stage-6/S11
DRY_RUN=1 ./run.sh                                                                        # the plan
ZIPFS="1.2" VARIANTS="ring pinned" REPEATS=1 RUN_S=30 RESULTS_NAME=s11-trial ./run.sh     # trial, about 2 min
./run.sh                                                                                  # the experiment, about 25 min
```

Results go to `results/<RESULTS_NAME>/`:
- `runs.tsv`;
- `env.txt`;
- `summary.tsv`: one row per run, with the driver's numbers plus `prom_hot_shard`, `prom_route_skew`,
  `prom_tx_p99_hot_ms` and `xact_s1..3`;
- `runs/`: each run's JSON and log.

## 6. What this script changes on my machine

- Writes and then deletes, per run: 120 `tenant_placement` rows and up to 10 `tenant_override` rows in the
  directory, and 120 `tenants` rows on the shards. Each placement and override also adds a `directory_audit` row,
  moves the map epoch on and publishes a `config.changed` event (kind `shard_map`, through the directory's outbox),
  so running services reload their maps. Those stay.
- Builds `@eventpulse/shard-router` (git-ignored `dist/`).
- Writes `infra/compose/textfile/ep_s11.prom` (removed at the end).
- No sudo, no sysctl, no docker commands.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S11 - Skewed tenant sizes and pinning.json`
(Dashboards -> New -> Import, then pick the Prometheus datasource). Zoom to a run with `runs.tsv`, and read from 15 s
after its start to its end. The numbers to quote are in `summary.tsv`
(`python3 ../../analyze.py table --all results/<name>/summary.tsv`).
