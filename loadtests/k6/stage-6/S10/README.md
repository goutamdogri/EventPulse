# S10 Hot partition in Kafka

Why this experiment and what I expect: see `notebook/stage-6/experiments/S10/Explanation.md`

S10 has three parts (`PARTS`), run one after another by `run.sh`:

| Part | What runs | What it measures |
| --- | --- | --- |
| `hot` | k6 `script.js`: one hot tenant at 80 % of 2000 events/s plus 9 normal tenants, through two ingest-api processes into `events.raw` (6 partitions), with the dev processor consuming; the hot tenant salted with K = 0, 1, 4, 8, 16 | events per partition and skew, processor lag and events per partition, watermark lag, state entries, p99 and status for hot / normal tenants |
| `golden` | the step 7b suites `tests/stream` `golden-salted` (K = 0, 1, 4, 8, 16) and `ordering-salted` (K = 1, 4, 8, 16), with their reports redirected into the results | correctness (Path B vs the reference, rule transitions), the merge cost (aggregate records, partials per window), state size, ordering violations across buckets |
| `partitions` | `partitions.mjs`: a keyed test topic grows from 4 to 8 partitions mid-stream | keys that moved, when producer and consumer notice, per-key ordering violations, lost and duplicated messages |

The shared `analyze.py jsonrow` writes one summary file per part.

## 1. Run the server

`make up` (Kafka, ingest-api, admin-api, processor, Prometheus, ClickHouse for the golden suite).
- Nothing may listen on :8001 / :8002 (`make api-multi`). The hot part starts two ingest-api processes there with
  `AUTH_SOURCE=postgres KAFKA_KEY_MODE=tenant SALTING=true HOT_LIST_POLL_MS=500`, pinned to cpus 0,6.
- The tenant-migrator's hot detector must be off (`HOT_DETECT=off`, or stop the migrator). It would salt the hot
  tenant by itself in the K = 0 runs; `run.sh` checks `:8100/hot-detector` and refuses.
- The golden part runs the suites the way `pnpm --filter @eventpulse/stream-tests test:e2e` does. It builds what
  they need first (`pretest:e2e`).

## 2. Run configuration

- **hot:**
  - K = 0 (not salted), 1, 4, 8, 16; 3 repeats, K order rotated.
  - 90 s each; the last 60 s are measured.
  - 2000 events/s: 1600/s hot, 400/s over 9 normal tenants.
  - Salting is set with admin `PUT /v1/admin/tenants/s10_hot/salting {buckets}`, or `DELETE` for K = 0, then 3 s of
    settling.
- **golden:** both suites once per repeat (3 runs).
- **partitions:**
  - 200 keys at 2000 msgs/s; 4 → 8 partitions at 20 s of 60 s.
  - The consumer starts at 30 s, so old and new partitions both hold unread data.
  - Producer and consumer metadata refresh every 5 s.
  - 3 repeats.

About 43 min in all. Knobs:
- hot: `PARTS`, `REPEATS`, `KS`, `TOTAL_RPS`, `HOT_SHARE`, `NORMALS`, `DURATION_S`, `MEASURE_S`, `PORTS`;
- partitions: `FROM`, `TO`, `KEYS`, `RATE`, `ALTER_AT_S`, `CONSUMER_DELAY_S`, `METADATA_REFRESH_MS`,
  `PART_DURATION_S`.

## 3. Instrumentation needed

- **Already there**:
  - ingest: `ep_ingest_produced_total{topic,partition}`, `ep_ingest_salted_events_total{buckets}`,
    `http_requests_total`, `http_request_duration_seconds` (job `eventpulse-nodejs`, 8000-8002);
  - processor: `ep_processor_consumer_lag{partition}`, `ep_processor_events_total{partition}`,
    `ep_processor_watermark_lag_seconds`, `ep_processor_state_entries`;
  - rule engine: `ep_agg_partials_per_window{tenant_class}`;
  - kafka-exporter: `kafka_consumergroup_lag`;
  - node_exporter: `node_cpu_seconds_total`.
- **ADDED BY S10**:
  - `partitions.mjs` writes `infra/compose/textfile/ep_s10.prom` (job `node`, removed at the end):
    `ep_s10_part_messages_total{partition}`, `ep_s10_part_violations_total`, `ep_s10_part_produced_total`,
    `ep_s10_part_received_total`.
  - Two additive test options:
    - `tests/stream/test/golden-salted.e2e-spec.ts` reads `GOLDEN_SALTED_REPORT`, the report path (default
      unchanged: `docs/generated/golden-salted.json`);
    - `ordering-salted.e2e-spec.ts` reads `ORDERING_SALTED_KS` (default `1,4,8`) and `ORDERING_SALTED_REPORT` (no
      report by default): partitions used, busiest partition's share and descents per K.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Produced per partition, skew | where the hot tenant's events land, per K |
| 1 | Processor lag and events per partition | whether the hot partition is saturated |
| 1 | Watermark lag, ingest p99 | the cost for everyone else, and that salting costs nothing at ingest |
| 2 | Salted events by K, state entries, partials per window | which K was live, and the merge / state cost |
| 2 | Partition increase: messages per partition, violations, produced vs received | the partitions part |
| 3 | CPU, consumer group lag (exporter) | resources |
| 4 | Offered vs produced, errors at ingest | validity |

## 5. Run it

```bash
cd loadtests/k6/stage-6/S10
DRY_RUN=1 ./run.sh                                                              # the plan
PARTS=hot KS="0 8" REPEATS=1 DURATION_S=40 RESULTS_NAME=s10-trial ./run.sh      # trial, about 2 min
./run.sh                                                                        # all three parts, about 43 min
```

Results go to `results/<RESULTS_NAME>/`:
- `runs.tsv`;
- `env.txt`;
- `summary-hot.tsv`, `summary-golden.tsv` (one row per repeat and K), `summary-partitions.tsv`;
- `runs/`: k6 summaries, ingest logs, the suites' reports and vitest logs, and the driver results and logs.

## 6. What this script changes on my machine

- Creates tenants `s10_hot` (limit 100000/s) and `s10_n0..8` (5000/s) with one API key each, through admin-api. The
  keys are kept in `.run/s10-tenants.env`.
- Sets and removes `s10_hot`'s salting (directory `hot_tenants`, epoch bumps). It is removed at the end.
- Sends about 1.6 M events into the dev `events.raw` topic. The processor and the sinks process them like any
  other events.
- The golden suites create and delete their own test topics. `partitions.mjs` creates a topic `s10-parts-*` and
  deletes it after each run.
- Builds the stream suites' packages and services (git-ignored `dist/`).
- Writes `infra/compose/textfile/ep_s10.prom` (removed at the end).
- No sudo, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S10 - Hot partition in Kafka.json` (Dashboards -> New ->
Import, then pick the Prometheus datasource). Zoom to one run with `runs.tsv`. Hot runs are 90 s; read the last
60 s. The summaries hold the numbers to quote.
