# W2 Crash the processor mid-window

Why this experiment and what I expect: see [notebook/stage-4/experiments/W2/Explanation.md](../../../../notebook/stage-4/experiments/W2/Explanation.md)

## 1. Run the server

There is no server to start by hand. Every run of the bench builds its own small pipeline on throw-away topics and stops it again:

```
paced producer --> source topic (1 partition) --> processor --> aggregate topic --> sink-clickhouse (role agg) --> agg_1m / agg_1h / agg_5m_s1m
                                              \-> sink-clickhouse (role raw) --> events_raw (for the SQL reference)
```

- The bench is [tests/stream/bench/w2.bench.ts](../../../../tests/stream/bench/w2.bench.ts). It reuses the stream e2e suite's helpers ([tests/stream/src/pipeline.ts](../../../../tests/stream/src/pipeline.ts)), which spawn `services/processor/dist/main.js` and `services/sink-clickhouse/dist/main.js` as child processes. That is why it runs through vitest ([tests/stream/vitest.config.w2.ts](../../../../tests/stream/vitest.config.w2.ts)): vitest resolves the suite's TypeScript imports. Nothing in it is a pass/fail test. Each run is one "test", so a failed run is recorded and the next one still starts.
- What must be running: Kafka (`ep-kafka1..3`), the schema registry, ClickHouse and Postgres (`make up`). Prometheus, node_exporter and Grafana are only needed for the dashboard.
- The bench uses the **test** databases of the e2e suite: ClickHouse `eventpulse_test` and the Postgres database of `services/sink-clickhouse/.env.test` (checkpoints and `dlq_meta`). It never touches the live pipeline's topics or tables. Every run has its own tenant (`w2_<id>`), topics, consumer groups and processor id (`t-idem-proc-<id>`), so the checkpoint rows of two runs never mix.
- The processor listens on `METRICS_PORT` (default 8042) so that Prometheus scrapes it as `job="eventpulse-processor"`, `instance="host.docker.internal:8042"`. `run.sh` refuses to start if that port is busy (a live processor may use 8040-8042).
- Nothing is CPU-pinned. The producer, the processor, the sink, Kafka, ClickHouse and Postgres share the host.

## 2. Run configuration

Three kinds of runs, all with one source partition. With one partition the replay after a restart is deterministic, so Path B can be compared with the baseline exactly.

| Phase | What happens | Checkpoint interval | Cells |
|---|---|---|---|
| `baseline` | no crash | `INTERVAL_MS` (5000) | 1 |
| `point` | at `CRASH_AT x DURATION_S` (30 s) the bench arms one crash point with `POST /debug/faults?faults=processor:<point>@1`. The next time the processor reaches that step it kills itself (SIGKILL) | `INTERVAL_MS` (5000) | 6 |
| `sweep` | a plain SIGKILL from the bench at a seeded random moment between 40 % and 60 % of the stream | each of `INTERVALS` | 4 |

The six crash points (defined in `packages/fault-injector/src/points.ts`):

| Point | Where the processor is when it dies |
|---|---|
| `after-update` | a batch merged into memory, nothing emitted, nothing checkpointed |
| `before-checkpoint` | state serialized, the checkpoint transaction not started |
| `during-checkpoint` | the state row updated inside the open transaction, the checkpoint row not |
| `after-checkpoint-before-emit` | checkpoint committed with unsent records in it, those records not produced |
| `after-emit-before-checkpoint` | aggregate records acknowledged by Kafka, the newer state not checkpointed |
| `after-side-output-before-checkpoint` | late records acknowledged by the late topic, the newer state not checkpointed. The late events arrive at 75 % of the stream, so this one dies about 15 s after it is armed |

After the crash the bench restarts the processor at once with fault injection off. It waits until everything is merged, flushes (`POST /debug/flush?watermark=inf`, the end of input), waits for the sink, and then measures.

Each repeat starts with its baseline. The order of the other 10 cells is rotated by 3 per repeat, so no cell always runs first or last. 3 repeats x 11 cells = 33 runs, about 52 minutes.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w2-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats of every cell |
| `PHASES` | `baseline point sweep` | which kinds of runs |
| `RATE` | 2000 | events/s produced (paced in 100 ms steps) |
| `DURATION_S` | 60 | seconds of stream per run: `RATE x DURATION_S` = 120,000 events |
| `SPAN_S` | 3600 | event time the stream covers. 1 h in 60 s: the 1 m windows fire about once per second |
| `LATE_N` | 200 | events about 44 min late at 75 % of the stream (beyond the 2 min lateness: side output) |
| `CRASH_AT` | 0.5 | when the point runs arm their crash point, as a fraction of `DURATION_S` |
| `INTERVAL_MS` | 5000 | `CHECKPOINT_INTERVAL_MS` of the baseline and point runs (the processor's default) |
| `INTERVALS` | `500 2000 5000 15000` | the sweep |
| `POINTS` | all six | crash points without the `processor:` prefix |
| `SESSION_TIMEOUT_MS` | 10000 | the processor's `CONSUMER_SESSION_TIMEOUT_MS`: how long the group waits for a dead member before giving its partition to the new one (the processor's own default is 30000) |
| `METRICS_PORT` | 8042 | the processor's HTTP port (scraped by Prometheus) |
| `HIT_TIMEOUT_MS` | 40000 | a crash point not reached this long after arming is recorded `NOT_HIT` and the process is killed by hand |
| `GAP_S` | 5 | pause between runs |
| `SEED` | 2 | the stream and the sweep's kill moments |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 | 1 = skip the build of the services / the test migrations |

Processor settings that the bench fixes for every run: `EARLY_EMIT=true`, `EARLY_EMIT_INTERVAL_MS=1000`, `TIMER_TICK_MS=200`, `LAG_POLL_MS=1000`, `WATERMARK_SHARE_INTERVAL_MS=500`, `DEBUG_FAULTS=true` for the first process only. Everything else is the processor's default (`ALLOWED_LATENESS_MS=120000`, `OUT_OF_ORDERNESS_MS=10000`, `CHECKPOINT_EVERY_EVENTS=50000`, `CONSUMER_MAX_BATCH_SIZE=1000`, dedup on).

What each run measures (columns of `summary.tsv`):

| Column | How |
|---|---|
| `arm_to_crash_ms` | from arming (or the SIGKILL) until the bench saw the process exit |
| `downtime_ms` | exit -> the new processor's `/readyz` is 200 (joined the group, partition restored) |
| `restore_ms` | load + decode + claim + rebuild the engine (`/debug/stats` -> `checkpoint.recovery.restoreMs`) |
| `recovery_ms` | assignment -> caught up to the log end seen at the restore (`checkpoint.recovery.doneMs`) |
| `crash_to_caught_up_ms` | `downtime_ms + recovery_ms` |
| `replayed`, `replay_s` | `ep_processor_replayed_events_total` of the new process (checkpoint offset -> log end at the restore), and the same in seconds of stream |
| `agg_records`, `dup_emissions`, `dup_final`, `dup_early`, `dup_late_update` | every record of the aggregate topic read back; a duplicate is a record whose (key, version) was already seen, split by the `kind` header |
| `diffs_1m`, `diffs_1h`, `diffs_5m_s1m` | windows of Path B (`agg_*` FINAL) that differ from the first baseline (`compareAggs`, tolerance 1e-9) |
| `ref_diffs_1h` | baseline only: Path B vs the SQL reference over `events_raw`, 1 h windows (the late events are inside the open 1 h window, so this must be 0) |
| `ckpts_per_s`, `ckpt_bytes_per_s`, `ckpt_busy_pct`, `cpu_pct`, `events_per_s`, `blob_bytes` | the checkpoint cost of the first process, from two scrapes of its `/metrics` (just after it is ready, and just before the crash) |
| `side_output`, `restored`, `fenced` | `ep_processor_side_output_total`, `ep_processor_restore_total{outcome="restored"}`, `ep_processor_checkpoints_total{outcome="fenced"}` (fenced must be 0) |

## 3. Instrumentation needed

prom-client defaults (`@prometheus-io/client`, `collectDefaultMetrics` in `services/processor/src/metrics.ts`):
- `process_cpu_seconds_total`, `process_resident_memory_bytes`, `nodejs_heap_size_used_bytes`, `nodejs_eventloop_lag_p99_seconds`

Processor metrics (`services/processor/src/metrics.ts`):
- `ep_processor_events_total`, `ep_processor_consumer_lag`, `ep_processor_emits_total{kind,window}`, `ep_processor_emit_errors_total`, `ep_processor_backpressure_pauses_total`, `ep_processor_side_output_total`
- `ep_processor_checkpoints_total{outcome}`, `ep_processor_checkpoint_duration_seconds` (histogram), `ep_processor_checkpoint_size_bytes{partition}`
- `ep_processor_restore_total{outcome}`, `ep_processor_recovery_duration_seconds` (histogram), `ep_processor_replayed_events_total`
- **ADDED BY W2** `ep_processor_checkpoint_bytes_total` (counter): blob bytes written by successful checkpoints. The size gauge only shows the last blob, so the write cost as bytes/s needs a counter. `services/processor/src/metrics.ts`, incremented in `services/processor/src/processor.ts` next to the size gauge.
- **ADDED BY W2** `ep_processor_restore_duration_seconds` (histogram, buckets 5 ms .. 10 s): assignment -> checkpoint loaded, decoded, claimed and the engine rebuilt, so the restore can be told apart from the catch-up inside `recovery_duration`. The same number is in `/debug/stats` as `checkpoint.recovery.restoreMs`. Same files.

Other code W2 added:
- **ADDED BY W2** `GET|POST /debug/faults?faults=<point>[@N]` in `services/processor/src/main.ts` (only with `DEBUG_FAULTS=true`). It calls `FaultInjector.arm()`, which already existed, so a crash point can be armed at a chosen moment instead of "the Nth hit since start". Hit counters restart from 0, so `@1` means the next hit. POST without `faults` disarms.
- **ADDED BY W2** `spawnProcessor` in `tests/stream/src/processes.ts` uses `METRICS_PORT` from its env when one is given (before, it always picked the next free test port).

node_exporter (`job="node"`):
- `node_cpu_seconds_total`, `node_memory_MemAvailable_bytes`

Prometheus' own `up` for the processor target.

## 4. Grafana panels

Every processor query has `job="eventpulse-processor",instance="host.docker.internal:8042"` (omitted below). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Events merged / s | `sum(rate(ep_processor_events_total[w]))` | the stream, the downtime gap and the catch-up spike |
| 1.2 | Processor up / down | `up` | each crash as a 0 |
| 1.3 | Consumer lag | `sum(ep_processor_consumer_lag)` | the backlog after the restart and how fast it drains |
| 2.1 | Checkpoints / s by outcome | `sum by (outcome)(rate(ep_processor_checkpoints_total[w]))` | about 1 / interval; fenced and error must be 0 |
| 2.2 | Checkpoint bytes / s and blob size | `sum(rate(ep_processor_checkpoint_bytes_total[w]))`, `sum(ep_processor_checkpoint_size_bytes)` | the write cost of the protocol and how big the state is |
| 2.3 | Checkpoint duration p50 / p99 | `histogram_quantile(0.5 / 0.99, sum by (le)(rate(ep_processor_checkpoint_duration_seconds_bucket[w])))` | the time of one checkpoint (serialize, gzip, transaction) |
| 2.4 | Replayed records per restore | `sum(increase(ep_processor_replayed_events_total[1m]))` | the replay work of each restart |
| 2.5 | Restore and recovery duration | `increase(…_sum[1m]) / increase(…_count[1m])` for `restore_duration` and `recovery_duration` | the restore alone vs restore + catch-up |
| 2.6 | Aggregate records / s by kind | `sum by (kind)(rate(ep_processor_emits_total[w]))` | early / final / late_update records, and the burst of re-emissions after a restart |
| 2.7 | Restores by outcome | `sum by (outcome)(increase(ep_processor_restore_total[1m]))` | one fresh per run, one restored per crash, never refused / corrupt / fenced |
| 3.1 | Processor CPU and checkpoint share | `rate(process_cpu_seconds_total[w])`, `sum(rate(ep_processor_checkpoint_duration_seconds_sum[w]))` | the whole process vs the time inside checkpoints |
| 3.2 | Processor memory | `process_resident_memory_bytes`, `nodejs_heap_size_used_bytes` | the state growing, dropping at the crash, rebuilt from the checkpoint |
| 3.3 | Host CPU by mode | `sum by (mode)(rate(node_cpu_seconds_total{mode!="idle"}[w])) / count of cpus` | whether the host itself was the limit |
| 4.1 | Fenced or failed checkpoints | `sum(increase(ep_processor_checkpoints_total{outcome!="ok"}[$__range]))` | must be 0 |
| 4.2 | Emit errors and backpressure | `sum(increase(ep_processor_emit_errors_total[1m]))`, `sum(increase(ep_processor_backpressure_pauses_total[1m]))` | should be 0 |
| 4.3 | Event loop lag p99 | `nodejs_eventloop_lag_p99_seconds` | a synchronous serialize + gzip of a big blob shows up here |
| 4.4 | Memory available | `node_memory_MemAvailable_bytes` | keep above 3 GB |

Verify in Grafana Explore that the processor is scraped during a run, and that the W2 counter exists:

```promql
up{job="eventpulse-processor",instance="host.docker.internal:8042"}
ep_processor_checkpoint_bytes_total{job="eventpulse-processor"}
```

## 5. Run it

All commands from the repo root.

```bash
# (a) the plan and the time estimate; builds, starts and measures nothing
make w2-dry

# (b) plumbing trial: one baseline and one SIGKILL at 5 s, ~3 min. Never quoted as a result
REPS=1 PHASES="baseline sweep" INTERVALS=5000 RESULTS_NAME=w2-trial loadtests/k6/stage-4/W2/run.sh

# (c) the full experiment: 33 runs, ~52 min
make w2-run

# (d) one cell by hand, e.g. only the during-checkpoint point, 3 repeats (the baseline is needed for the diffs)
PHASES="baseline point" POINTS=during-checkpoint RESULTS_NAME=w2-during loadtests/k6/stage-4/W2/run.sh

# charts of a finished run (results/<name>/charts/)
make w2-chart NAME=w2-20261216-1300
```

`run.sh` does, in order: print the plan; check that the containers run, that `METRICS_PORT` is free and that 3 GB of memory are available; build the processor, sink-clickhouse and the suite's packages; apply the test migrations (`make migrate-test ch-migrate-test`, idempotent); write `env.txt`; start the bench.

To watch a run from another terminal:

```bash
# the processor of the current run
curl -s localhost:8042/debug/stats | jq '.partitions[] | {events, position, checkpoint: .checkpoint.recovery}'
# what is armed and how often each crash point was reached
curl -s localhost:8042/debug/faults | jq
```

Results in `loadtests/k6/stage-4/W2/results/<RESULTS_NAME>/`:
- `plan.tsv`: every run with its phase, scenario, interval and planned crash moment
- `runs.tsv`: one line per run with `start_epoch`, `crash_epoch`, `ready_epoch`, `end_epoch` and the status (`OK`, `NOT_HIT`, `WRONG_EXIT`, `ERROR`). These are the windows to zoom the dashboard to
- `summary.tsv`: one line per run with every measurement (section 2)
- `runs.jsonl`: the same plus, for a run that was not OK, the error and the last 4 KB of both processors' logs
- `env.txt`: date, commit, machine, the settings
- `charts/`: from `make w2-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Builds `dist/` of the processor, sink-clickhouse and some packages (`pnpm ... build`).
- Applies pending migrations to the **test** databases (`make migrate-test ch-migrate-test`).
- Per run: creates 4 Kafka topics and deletes them at the end of the run; writes rows for one tenant into ClickHouse `eventpulse_test` (`events_raw`, `agg_*`, `late_events`), and two checkpoint rows for one processor id into the test Postgres. These rows are not deleted. They are small and keyed by tenant / processor id, so later runs and the e2e suite do not see them.
- Kills only the processors the bench started itself (SIGKILL through the crash point, or from the bench), and the sink at the end of each run.

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W2 - Crash the processor mid-window.json](../../../../infra/observability/dashboards/stage-4/W2%20-%20Crash%20the%20processor%20mid-window.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one run at a time: take `start_epoch` and `end_epoch` of a line of `runs.tsv` and set them as the time range. Then:
1. Row 1: where the gap (downtime) and the catch-up spike are, and that the lag returns to zero.
2. Row 2: the checkpoint rate and bytes before the crash, then the restore, the replayed records and the burst of re-emitted records after it.
3. Row 3: whether checkpointing shows up in the processor's CPU at short intervals.
4. Row 4: fenced/failed checkpoints and emit errors must be 0 for the run to count.

The equality result (`diffs_*`) and the duplicate counts are only in `summary.tsv`: Prometheus cannot see what is in ClickHouse.
