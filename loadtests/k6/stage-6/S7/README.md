# S7 Redis resharding under load

Why this experiment and what I expect: see `notebook/stage-6/experiments/S7/Explanation.md`

S7 changes the Redis rings while ingest traffic runs and compares the three reshard strategies of
`packages/redis-ring` (`RING_STRATEGY`). The load is 120 tenants, each sending 12 events/s against a limit of 8/s
(burst 24), through two ingest-api processes (:8001, :8002). Each tenant's token bucket lives on the limiter ring
(`rl:tb:{tenant}`), and its config and API key are in the cache ring (`cfg:{tenant}`, `key:{sha256}`). At t = 30 s a
node joins both rings (`redis-rl-4` to the limiter ring, `redis-cache-3` to the cache ring). At t = 105 s it leaves
again. The shared `loadtests/k6/analyze.py` writes one summary row per run (`jsonrow`).

## 1. Run the server

Start the dev stack with `make up`. It starts the Redis ring nodes, the spares `redis-rl-4` / `redis-cache-3` included,
plus pg-directory, the shards, Kafka, admin-api and Prometheus/Grafana. Then stop the ingest-api that `make up`
started, or at least make sure nothing listens on :8001 / :8002 (`make api-multi` uses those ports). `run.sh` starts
its own two ingest-api processes for every run, with `services/ingest-api/.env` plus these settings:
`AUTH_SOURCE=postgres`, `REDIS_RINGS=on`, `RING_STRATEGY=<variant>`, `RING_DUAL_READ_WINDOW_MS=60000`,
`LIMITER_ALGORITHM=token`, `LIMITER_MODE=direct`, `CACHE_L1_MAX_ENTRIES=16`, `KAFKA_TOPIC=s7-events`. They run pinned
to cpus 0,6, and k6 runs on 3,9,4,10. Build ingest-api first (`pnpm --filter @eventpulse/ingest-api build`).

## 2. Run configuration

| Variant | `RING_STRATEGY` | The node joins (t = 30 s) | The node leaves (t = 105 s) |
| --- | --- | --- | --- |
| `none` | dual-read | nothing (the control run) | nothing |
| `immediate` | immediate | `ring add` | `ring remove --force` |
| `dual-read` | dual-read | `ring add` | `ring remove --force` (the old node still answers during the 60 s window) |
| `drain` | drain | `ring add` | `ring drain --move --remove` (the mover copies every key before the removal) |

- Every run starts from the seed rings (`ring reset`), with `FLUSHALL` on all 7 ring nodes and fresh ingest-api
  processes. It lasts 165 s.
- k6 counts every request in its window: `steady` (the first 30 s), `after_add` and `after_remove` (15 s each),
  `between` and `tail`. The Prometheus columns use 15 s windows: the one before each change and the one after it.
- 3 repeats, with the variant order rotated per repeat: 12 runs, about 42 min.
- Expected moved tenants (computed with the ring library in `env.txt`): 27 of 120 on the limiter ring (3 → 4 nodes)
  and 37 of 120 on the cache ring (2 → 3).

Knobs: `VARIANTS`, `REPEATS`, `TENANTS`, `LIMIT_RATE`, `LIMIT_BURST`, `RATE_PER_TENANT`, `ADD_AT_S`, `REMOVE_AT_S`,
`DURATION_S`, `WINDOW_S`, `DUAL_READ_WINDOW_MS`, `CACHE_L1`, `PORTS`.

## 3. Instrumentation needed

All of these already exist (Stage 5 and Stage 6 step 5a); S7 adds no code.

- Limiter:
  - `ep_ratelimit_requests_total{tenant,decision}`
  - `ep_limiter_state_reset_total{ring,reason}`
  - `ep_limiter_state_migrated_total{ring,result}`
  - `ep_ingest_limiter_errors_total`
- Cache:
  - `ep_cache_requests_total{cache,level,result}`
  - `ep_cache_origin_loads_total{cache,outcome}`
  - `ep_cache_l2_reshard_fallback_total{result}`
- Ring:
  - `ep_ring_epoch`
  - `ep_ring_reshard_window_active`
  - `ep_ring_lookups_total`
  - `ep_ring_ownership_ratio`
  - `ep_redis_shard_ops_total`
  - `ep_ring_drain_keys_remaining`
- HTTP: `http_requests_total`, `http_request_duration_seconds` (job `eventpulse-nodejs`, scraped every 1 s on
  8000-8002).
- Redis: `redis_db_keys`, `redis_memory_used_bytes`, `redis_up` (job `redis-ring`).
- Postgres: `pg_stat_database_xact_commit`.
- node_exporter: `node_cpu_seconds_total`.
- k6 (in the run's `*.k6.json`): `s7_latency_<window>` and `s7_<window>_<accepted|limited|other_4xx|server_5xx|error>`.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Accepted vs limited requests | the over-admission spike when buckets move without their state |
| 1 | Limiter state: reset vs migrated | whether the moved tenants' buckets were carried over |
| 1 | Cache L2 hit ratio | the cold-cache dip |
| 1 | Origin loads | how many cache misses reached Postgres |
| 1 | Request latency p99 | the price of dual-read and migrate-in |
| 1 | Errors | that the change itself breaks nothing |
| 2 | Ring epoch and reshard window | when each process saw the change |
| 2 | Lookups per node, ownership share | the new node taking and giving back its share |
| 2 | Cache reshard fallback | cold misses avoided by asking the previous owner |
| 2 | Keys per Redis node | what the drain mover moved and what was left behind |
| 2 | Redis commands per node | the extra reads on the previous owner |
| 3 | Postgres transactions, CPU, Redis memory | resource side of the change |
| 4 | Offered load, ring nodes up | validity of every window |

## 5. Run it

```bash
cd loadtests/k6/stage-6/S7
DRY_RUN=1 ./run.sh                                                     # the plan, nothing started
VARIANTS="immediate" REPEATS=1 TENANTS=40 RESULTS_NAME=s7-trial ./run.sh   # plumbing trial, about 4 min
./run.sh                                                               # the experiment, about 42 min
```

The first run seeds tenants `s7_t000` ... `s7_t119` through admin-api, with their limits and one API key each, and
keeps the keys in `.run/s7-tenants.env` (later runs reuse them). Results go to `results/<RESULTS_NAME>/`:
- `runs.tsv`: test id, variant, start and end epoch, status.
- `env.txt`.
- `summary.tsv`: one row per run, with the k6 numbers per window and the Prometheus numbers per window.
- `runs/`: the k6 summary, server output and ring command log of every run.

`python3 ../../analyze.py table --all results/<name>/summary.tsv` prints the table again.

## 6. What this script changes on my machine

- Changes the `limiter` and `cache` ring memberships in pg-directory (epoch + 1 per command). At the end, and before
  every run, it runs `ring reset` (back to the seed nodes, with a newer epoch).
- Runs `FLUSHALL` on all 7 ring Redis nodes before every run: cached config, API keys and buckets are lost there, and
  running services refill them.
- Creates 120 tenants `s7_t*` with limits and API keys (kept), and the Kafka topic `s7-events` (retention 1 h).
- Starts and stops two ingest-api processes on :8001 / :8002.
- No sudo, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S7 - Redis resharding under load.json` (Dashboards -> New
-> Import, then pick the Prometheus datasource). Zoom to one run with the epochs in `runs.tsv`; the add is at
start + 30 s and the remove at start + 105 s. Compare the same variant across repeats before comparing variants.
