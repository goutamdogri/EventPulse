# S12 Stale shard map and control-plane failure

Why this experiment and what I expect: see `notebook/stage-6/experiments/S12/Explanation.md`

`driver.mjs` starts real `ShardRouter`s in one process:
- 4 **writers**, each writing a moving tenant T and a neighbour tenant N in a loop;
- 2 **observers** that only hold the map;
- 1 **placer** that tries to create new tenants.

Every router reaches the directory through a TCP proxy inside the driver (127.0.0.1:16532 → PgBouncer :6432; 16432 is taken by the Toxiproxy "pgbouncer" proxy), so
"the directory is down" means the driver cuts that proxy. The rest of the dev stack keeps its directory. The shards
are reached directly.

Map changes reach the routers as the real `config.changed` events: directory outbox → outbox-relay → Kafka → a
consumer in the driver. The driver hands each event to `router.onEvent` at once, late, or never, depending on the
variant. Every router also polls every 5 s.

The map change is a tenant move of T from s2 to s3, done the way the migrator's cutover does it: a `freezing`
fence, the directory flip, then a `moved` fence. No data is copied.

| Variant | What happens at 10 s |
| --- | --- |
| `event` | move; events delivered as they arrive |
| `event-delay` | move; events 2 s late |
| `poll-only` | move; events dropped (routers learn by poll, writers also from the fence) |
| `poll-only-nofence` | move without fences; events dropped |
| `down` | directory refuses connections for 20 s |
| `down-hang` | directory hangs (connections open, no answers) for 20 s |
| `flip-then-down` | move, then the directory refuses for 20 s at once |

## 1. Run the server

`make up`: PgBouncer :6432 with the directory and shards s2, s3, the schema registry :8081, Kafka, outbox-relay
(it publishes the directory's `config.changed`), Prometheus and node_exporter (textfile).
- Port 16532 must be free.
- No ingest-api, admin-api or tenant-migrator is needed. The running services do receive the run's
  `config.changed` events, and they just reload their maps.

## 2. Run configuration

- 7 variants × 3 repeats, the order rotated per repeat: 21 runs, about 19 min.
- Each run is 40 s: warm 10 s, the change at 10 s, outages of 20 s (restored at 30 s), then 10 s more.
- Writers write T every 20 ms and N every 50 ms (about 45/s and 18/s per writer, plus the transaction time).
- Placements (outage variants only) run once a second from the change on.
- Routers poll every 5000 ms (the services' default, `SHARD_MAP_POLL_MS`).
- The driver is pinned to cpus 3,9,4,10.

Knobs: `REPEATS`, `VARIANTS`, `FROM`, `TO`, `WRITERS`, `OBSERVERS`, `POLL_MS`, `EVENT_DELAY_MS`, `WARM_S`,
`DOWN_S`, `RUN_S`, `WRITE_PAUSE_MS`, `NEIGHBOUR_PAUSE_MS`, `PROXY_PORT`, `DRIVER_CPUS`.

## 3. Instrumentation needed

- **Already there** (`packages/shard-router`, registered by every router): `ep_shard_map_epoch{service}`,
  `ep_shard_map_age_seconds{service}`, `ep_shard_map_refresh_total{service,trigger,result}`,
  `ep_fenced_writes_total{shard,reason}`, `ep_shard_route_errors_total{reason}`, `ep_shard_tx_duration_seconds`,
  `ep_shard_route_total`. node_exporter gives `node_cpu_seconds_total`.
- **ADDED BY S12**: `driver.mjs` writes `infra/compose/textfile/ep_s12.prom` (job `node`, removed at the end). It
  holds the router metrics above and:
  - `ep_s12_writes_total{tenant,shard,result}`;
  - `ep_s12_misrouted_total`;
  - `ep_s12_placements_total{result}`;
  - `ep_s12_directory_reachable`;
  - `ep_s12_stale_routers`;
  - `ep_s12_run_active{variant}`.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Directory reachable, writes by tenant / result | the data plane keeps working through an outage |
| 1 | Misrouted writes, stale routers, epoch and map age per router | the stale window and whether it is safe |
| 2 | Fenced writes, refreshes by trigger, placements, routing errors, tx duration | how routers learn; tenant creation |
| 3 | CPU | Postgres and driver cpus |
| 4 | Neighbour write failures | must stay 0 |

## 5. Run it

```bash
cd loadtests/k6/stage-6/S12
DRY_RUN=1 ./run.sh                                                         # the plan
VARIANTS="poll-only down" REPEATS=1 RESULTS_NAME=s12-trial ./run.sh        # trial, about 2 min
./run.sh                                                                   # the experiment, about 19 min
```

Results go to `results/<RESULTS_NAME>/`:
- `runs.tsv`;
- `env.txt`;
- `summary.tsv`: one row per run, with the driver's numbers plus `prom_stale_routers_max`, `prom_map_age_max_s` and
  `prom_refresh_errors`;
- `runs/`: each run's JSON and log.

## 6. What this script changes on my machine

- Per run, tenants `s12_t_*` and `s12_n_*` (placement, a `tenants` row on s2 and s3, `webhook_endpoints` rows) and
  the new tenants `s12_new_*` of the outage variants. All are deleted at the end of the run.
- A `tenant_fence` row on s2 during the move variants (deleted).
- Each move and new-tenant placement is a real directory change: the epoch moves on, a `directory_audit` row is
  written (it stays), and a `config.changed` event goes to Kafka.
- Builds `@eventpulse/shard-router` and `@eventpulse/kafka-config` (git-ignored `dist/`).
- Opens 127.0.0.1:16532 while a run is active.
- Writes `infra/compose/textfile/ep_s12.prom` (removed at the end).
- No sudo, no docker commands: the real `pg-directory` container is never stopped.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S12 - Stale shard map and control-plane failure.json`
(Dashboards -> New -> Import, then pick the Prometheus datasource). Zoom to one run with `runs.tsv`; the change is
10 s after its start. The numbers to quote are in `summary.tsv`
(`python3 ../../analyze.py table --all results/<name>/summary.tsv`).
