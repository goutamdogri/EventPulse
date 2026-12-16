# W13 Custom vs Kafka Streams

Why this experiment and what I expect: see [notebook/stage-4/experiments/W13/Explanation.md](../../../../notebook/stage-4/experiments/W13/Explanation.md)

## 1. Run the server

There is no server to start by hand. [run.sh](run.sh) builds both engines and starts the harness [tests/stream/bench/w13.bench.ts](../../../../tests/stream/bench/w13.bench.ts), which runs one engine at a time against its own throw-away topics:

```
custom:        golden producer --> Kafka (3 partitions) --> services/processor (:8042) --> aggregates topic --> sink agg role (:8032) --> agg_1m (Path B)
kafka streams: golden producer --> Kafka (3 partitions) --> kstreams/ app (:8040) --> repartition topic --> RocksDB window store (+ changelog)
                                                                                 --> suppress buffer (+ changelog) --> output topic (JSON finals)
```

- [kstreams/](kstreams/) is a small Maven project: [Main.java](kstreams/src/main/java/eventpulse/w13/Main.java) (the topology between `TOPOLOGY BEGIN` and `TOPOLOGY END`, plus a `/metrics` and `/health` endpoint) and [pom.xml](kstreams/pom.xml) (Kafka Streams 4.0.0, Jackson, a shaded jar).
- Needs `make up` (ClickHouse, Kafka, Schema Registry, Postgres), Java 17+ and Maven, and `services/sink-clickhouse/.env.test`.
- Ports 8040 (Kafka Streams), 8042 (custom processor) and 8032 (sink) must be free: they are Prometheus targets.
- Nothing is CPU-pinned; one engine runs at a time.

Both engines implement the same thing:

| | custom (`services/processor`) | Kafka Streams (`kstreams/`) |
|---|---|---|
| Input | the API's JSON envelope, event time = `occurred_at` | the same |
| Window | 1 minute tumbling (the custom engine also computes 1h and 5m_s1m) | 1 minute tumbling |
| Parallelism | one lane per source partition, one Node process | key `tenant\|type` (a repartition topic), 1 stream thread |
| Late data | watermark = max seen - 10 s; a fired window takes late events until watermark >= end + 120 s, then side output | grace 130 s: accepted while stream time < end + 130 s, then dropped |
| Emission | finals (`EARLY_EMIT=false`) plus late updates | finals only (`suppress(untilWindowCloses)`) |
| State | in memory, checkpointed to Postgres every 5 s / 50,000 events | RocksDB window store and suppress buffer, each with a changelog topic |
| Guarantee | replays after a crash; Path B replaces by key and version | `at_least_once` (ks-alos) or `exactly_once_v2` (ks-eos) |

## 2. Run configuration

3 repeats x 3 engines (custom, ks-alos, ks-eos), the order rotated per repeat, about 22 minutes plus the build. Every run:

| Phase | What happens |
|---|---|
| A. clean drain | 300,000 events over 2026-11-28 00:00-03:00 (2 % of them moved back 10-600 s: late) and a closing event per partition and type at 04:00 are produced while the engine is stopped; the engine starts and reads them. `drain_s` = start until every source partition is read; `e2e_s` = start until all 720 (type, minute) windows are final in the output |
| B. crash | the same for 05:00-08:00, from A's state; SIGKILL when half of the backlog is read, restart at once. `restart_ready_s`, `crash_drain_s`, `dup_records_b` (output records beyond one per window) |
| C. restore | graceful stop and restart. Kafka Streams with its state directory deleted first, so it restores from the changelog topics. `restore_ready_s`, `restored_records` |

Every run gets the same events (same seeds), so the windows can be compared across engines.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w13-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats |
| `ENGINES` | `custom,ks-alos,ks-eos` | engines, rotated per repeat |
| `BACKLOG` | 300000 | events per backlog |
| `LATE_FRAC` | 0.02 | share of events moved back 10-600 s |
| `SESSION_TIMEOUT_MS` | 10000 | consumer session timeout, both engines |
| `GRACE_MS` | 130000 | Kafka Streams grace (= 10 s out-of-orderness + 120 s allowed lateness) |
| `KS_HEAP` | 512m | JVM `-Xmx` |
| `KS_COMMIT_INTERVAL_MS` | (Kafka Streams default) | 30,000 for at_least_once, 100 for exactly_once_v2 |
| `METRICS_PORT` / `KS_METRICS_PORT` / `SINK_METRICS_PORT` | 8042 / 8040 / 8032 | |
| `PHASE_TIMEOUT_S` | 600 | longest wait for one phase |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 / 0 | 1 = skip the builds / the test-database migrations |

What each run records:

| File | Columns |
|---|---|
| `summary.tsv` (per run) | `drain_s`, `eps`, `e2e_s`, `cpu_s_drain`, `cpu_ms_per_1k`, `rss_mb_peak`; correctness of A: `win_expected`, `win_equal`, `win_short`, `win_over`, `win_missing` (against ALL produced events), `counted_a`, `dropped_a`, `diff_vs_custom_windows`, `diff_vs_custom_events`; crash: `killed_at_read`, `restart_ready_s`, `crash_drain_s`, `crash_e2e_s`, `dup_records_b`, `counted_b`, `dropped_b`, `diff_vs_custom_windows_b`; restore: `restore_ready_s`, `restored_records`, `changelog_records`, `internal_topics`, `state_dir_mb` |
| `windows.tsv` | every (type, minute) of backlog A: the engine's count and the count of all produced events |
| `samples.tsv` (every second) | `phase`, records read, the end, the engine's CPU seconds and RSS, final windows so far |
| `loc.tsv` | code lines (no blank or comment-only lines) of the custom windowing engine, the processor service, their specs, the Kafka Streams topology, the whole Main.java and the pom |
| `ks-<run>.log` | the Kafka Streams app's output (its topology description first) |

## 3. Instrumentation needed

The Kafka Streams app has its own `/metrics` (`job="eventpulse-processor"`, instance :8040): `w13_ks_records_total`, `w13_ks_input_position{partition}`, `w13_ks_output_total`, `w13_ks_dropped_records_total` (Kafka Streams' `dropped-records-total`), `w13_ks_bad_records_total`, `w13_ks_process_total`, `w13_ks_commit_total`, `w13_ks_restored_records_total`, `w13_ks_restore_seconds`, `w13_ks_running_after_seconds`, `w13_ks_state{state}`, `w13_ks_state_dir_bytes`, `w13_ks_heap_used_bytes`, `process_cpu_seconds_total`, `process_resident_memory_bytes`.

Custom (existing): `ep_processor_events_total`, `ep_processor_consumer_lag`, `ep_processor_side_output_total`, `ep_processor_dlq_total`, `process_cpu_seconds_total`, `process_resident_memory_bytes` (:8042); `ep_ch_sink_rows_inserted_total` (:8032). node_exporter: `node_cpu_seconds_total`.

## 4. Grafana panels

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Events read / s | `rate(ep_processor_events_total[w])` (:8042), `rate(w13_ks_records_total[w])` (:8040) | throughput on the same backlog |
| 1.2 | Final windows written / s | `rate(ep_ch_sink_rows_inserted_total{role="agg"}[w])`, `rate(w13_ks_output_total[w])` | the output side |
| 2.1 | Consumer lag (custom) | `ep_processor_consumer_lag` | drain, crash gap, restart |
| 2.2 | Kafka Streams state | `w13_ks_state` by state | REBALANCING -> RUNNING after each start |
| 2.3 | Restore and state directory | `w13_ks_restored_records_total`, `w13_ks_state_dir_bytes` | changelog restore, RocksDB on disk |
| 3.1 | Engine CPU | `rate(process_cpu_seconds_total[w])` both | Node vs JVM |
| 3.2 | Engine memory | `process_resident_memory_bytes` both | |
| 3.3 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | |
| 4.1 | Late events dropped | `increase(ep_processor_side_output_total[1m])`, `increase(w13_ks_dropped_records_total[1m])` | about 4,800 per backlog for each |
| 4.2 | Bad records and dead letters | `increase(w13_ks_bad_records_total[1m])`, `increase(ep_processor_dlq_total[1m])` | must be 0 |
| 4.3 | Kafka Streams commits / s | `rate(w13_ks_commit_total[w])` | 30 s vs 100 ms commit interval |

Verify in Grafana Explore during a Kafka Streams run:

```promql
sum(rate(w13_ks_records_total{job="eventpulse-processor",instance="host.docker.internal:8040"}[1m]))
```

## 5. Run it

From the repo root.

```bash
# (a) the plan; starts and measures nothing
make w13-dry

# (b) plumbing trial: one repeat, a small backlog. Never quoted as a result
REPS=1 BACKLOG=50000 RESULTS_NAME=w13-trial loadtests/k6/stage-4/W13/run.sh

# (c) the full experiment: 3 repeats x 3 engines
make w13-run

# charts of a finished run (results/<name>/charts/)
make w13-chart NAME=w13-20261216-2200
```

`run.sh` does, in order: print the plan; check the containers, the ports, Java, Maven and the test env file; write `env.txt` and `loc.tsv`; build the services and the Kafka Streams jar (`mvn -q package`); migrate the test databases; run the bench.

Results in `loadtests/k6/stage-4/W13/results/<RESULTS_NAME>/`:
- `runs.tsv`: one line per run with `engine`, `start_epoch`, `a_epoch`, `b_epoch`, `kill_epoch`, `c_epoch`, `end_epoch` and the status: the windows to zoom the dashboard to
- `summary.tsv`, `windows.tsv`, `samples.tsv`, `loc.tsv`, `ks-<run>.log`, `runs.jsonl`: section 2
- `env.txt`: date, commit, machine, Node, Java, Kafka Streams and broker versions, the run's settings
- `charts/`: from `make w13-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- The first `mvn package` downloads Kafka Streams 4.0.0, Jackson, slf4j and the shade plugin from Maven Central into `~/.m2`; the jar goes to `kstreams/target/` (git-ignored).
- Builds the services (`pnpm ... build`), migrates the test databases (`make migrate-test ch-migrate-test`).
- Creates and deletes throw-away Kafka topics (Kafka Streams also creates and the bench deletes its internal topics `w13-<engine>-<id>-*`), and consumer groups.
- Kafka Streams' state goes to `results/<name>/state-<run>/` and is deleted after each run.

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W13 - Custom vs Kafka Streams.json](../../../../infra/observability/dashboards/stage-4/W13%20-%20Custom%20vs%20Kafka%20Streams.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one run at a time (a line of `runs.tsv`):
1. Row 1 from `a_epoch` to `b_epoch`: the height and width of the read burst is the clean throughput.
2. Row 2 around `kill_epoch`: the gap until the restart, the Kafka Streams state going through REBALANCING; around `c_epoch` the restore.
3. Row 3: CPU and memory of the two runtimes.
4. Row 4: late drops of the same size, no bad records.

Throughput, correctness, duplicates, restart and restore times are in `summary.tsv`; the code size is in `loc.tsv`.
