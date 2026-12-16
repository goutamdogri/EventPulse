# W11 Time pitfalls

Why this experiment and what I expect: see [notebook/stage-4/experiments/W11/Explanation.md](../../../../notebook/stage-4/experiments/W11/Explanation.md)

## 1. Run the server

There is no server to start by hand. [run.sh](run.sh) starts the harness [tests/stream/bench/w11.bench.ts](../../../../tests/stream/bench/w11.bench.ts), which builds a full Stage 4 pipeline per repeat on throw-away topics, like the stream tests:

```
events written in 7 zones --normalizeOccurredAt (the ingest API's parser)--> golden producer --> Kafka (3 partitions)
     --> processor (:8042, Path B windows) --> sink agg role --+--> ClickHouse test database
     --> sink raw role --> events_raw --> Path A views --------+
bench: expected windows from the epoch ms  vs  Path B / Path A rows;  reference diffs;  pitfalls on the same events
```

- Needs `make up` (ClickHouse, Kafka, Schema Registry, Postgres) and `services/sink-clickhouse/.env.test`; port 8042 free (it is a Prometheus target).
- It is a correctness experiment: no load, about one minute per repeat.
- Nothing is CPU-pinned.

## 2. Run configuration

**The events** (about 2,330, the same in every repeat apart from their ids). Each `occurred_at` is written as a client in some zone would send it: the local wall clock plus its offset (`2026-11-28T05:30:00.000+05:30`). It is normalized by the ingest API's own parser (`normalizeOccurredAt`) before it is produced, as the API would do. The event's type is its case name, so every case has its own windows.

| Set | Cases | Events |
|---|---|---|
| boundary | `utc_midnight` (2026-11-28 00:00Z), `ist_midnight` (00:00 +05:30), `npt_midnight` (00:00 +05:45), `month_end` (2026-12-01), `year_end` (2027-01-01), `eu_dst_spring` / `eu_dst_fall` (Berlin, 2026-03-29 / 2026-10-25 01:00Z), `us_dst_spring` / `us_dst_fall` (New York, 2026-03-08 07:00Z / 2026-11-01 06:00Z) | per case 5 instants (-30 min, -1 ms, the boundary, +1 ms, +30 min) x 7 ways of writing them (Z, +05:30, +05:45, -08:00, +14:00, -12:00, the case's local zone) = 35; 315 in all |
| sweep | the local days 2026-03-29 and 2026-10-25 in Berlin, 2026-03-08 and 2026-11-01 in New York, 2026-11-27 in India (+05:30) and Nepal (+05:45) | one event every 10 min for 56 h around the day, with the zone's real offset at that instant: 336 per day, 2,016 in all |

The stream goes in event-time order (March 2026 to January 2027), so no event is late.

**The checks**, every repeat:
1. **Windows**: expected counts per (case, window) computed from the epoch milliseconds (`floor(ms / size) x size`) vs Path B and Path A rows, for 1m, 1h and 5m_s1m; reference vs Path A / Path B per window (`diffs()`).
2. **Naive parsing**: the same strings read without their offset (the wall clock taken as UTC): events that land in another 1m or 1h window or UTC day.
3. **Local daily rollups**, per sweep day: the events of the local day (from the epoch ms and the zone) vs the sum of Path B's 1h windows that start in that local day; how many events such a rollup puts in the wrong local day; the same local day counted by ClickHouse (`toDate(occurred_at, tz)`); the number of UTC hours in the local day; local hour labels that cover two UTC hours (`formatDateTime(occurred_at, '%Y-%m-%d %H', tz)`).
4. **The API parser** on 17 tricky strings (no zone, `+0530`, `24:00`, `2026-02-29`, a Berlin wall time that does not exist, the repeated hour written with each offset, ...).

3 repeats, about 4 minutes (plus the build).

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w11-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats (each a fresh pipeline) |
| `METRICS_PORT` | 8042 | the scraped processor's port |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 / 0 | 1 = skip the pnpm build / the test-database migrations |

What each run records:

| File | Columns |
|---|---|
| `summary.tsv` (per repeat) | `events`, `boundary_events`, `sweep_events`, `raw_final`; `b_mismatch_*` / `a_mismatch_*` (window keys whose count differs from the expected one) for 1m, 1h, 5m; `diffs_ref_b`, `diffs_ref_a`; `side_output`; `naive_wrong_1h`, `naive_wrong_utc_day`; `local_misattributed_whole_hour_zones`, `local_misattributed_half_hour_zones`, `local_diff_abs`, `ch_local_mismatch`; `ingest_rejected`, `ingest_unexpected` |
| `localday.tsv` (per repeat, sweep) | `true_events`, `from_1h_windows`, `diff`, `misattributed`, `ch_local_events`, `utc_hours_in_day`, `local_hour_labels`, `labels_two_utc_hours` |
| `naive.tsv` (per case) | `events`, `wrong_1m`, `wrong_1h`, `wrong_utc_day` |
| `ingest.tsv` (per string) | `expect`, `accepted`, `normalized`, `error`, `note` |
| `events.tsv` | every event as sent, its UTC instant and its expected 1h window |

## 3. Instrumentation needed

No new metric. The verdict is computed by the bench from ClickHouse (Path A, Path B, `events_raw FINAL`) and from the API's parser. Processor (`job="eventpulse-processor"`, :8042): `ep_processor_events_total`, `…window_assignments_total`, `…watermark_ms`, `…fired_windows_total`, `…emits_total`, `…open_windows`, `…late_events_total`, `…side_output_total`, `…decode_errors_total`, `…dlq_total`, `…duplicates_total`, `process_resident_memory_bytes`. node_exporter: `node_cpu_seconds_total`.

## 4. Grafana panels

Processor queries have `job="eventpulse-processor",instance="host.docker.internal:8042"` (omitted).

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Events and window assignments | `increase(ep_processor_events_total[1m])`, `increase(…window_assignments_total[1m])` | about 2,330 and 7 x that per run |
| 1.2 | Watermark | `max(ep_processor_watermark_ms)` | ten months of event time in seconds |
| 2.1 | Windows fired / s | `rate(…fired_windows_total[w])` | bursts as the watermark jumps |
| 2.2 | Emits / s | `rate(…emits_total[w])` | Path B records |
| 2.3 | Open windows | `sum by (window) (…open_windows)` | 0 after each run's flush |
| 3.1 | Processor memory | `process_resident_memory_bytes` | |
| 3.2 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | |
| 4.1 | Late events and side output | `increase(…late_events_total[1m])`, `increase(…side_output_total[1m])` | must be 0 |
| 4.2 | Decode errors and dead letters | `increase(…decode_errors_total[1m])`, `increase(…dlq_total[1m])` | must be 0 |
| 4.3 | Duplicates skipped | `increase(…duplicates_total[1m])` | must be 0 |

## 5. Run it

From the repo root.

```bash
# (a) the plan; starts and measures nothing
make w11-dry

# (b) plumbing trial: one repeat, ~1 min after the build. Never quoted as a result
REPS=1 RESULTS_NAME=w11-trial loadtests/k6/stage-4/W11/run.sh

# (c) the full experiment: 3 repeats
make w11-run

# charts of a finished run (results/<name>/charts/)
make w11-chart NAME=w11-20261216-2100
```

`run.sh` does, in order: print the plan; check the containers, the port and the test env file; write `env.txt` (with the host time zone and the time zone database versions of Node and ClickHouse); build; migrate the test databases; run the bench.

Results in `loadtests/k6/stage-4/W11/results/<RESULTS_NAME>/`:
- `runs.tsv`: one line per repeat with `start_epoch`, `produced_epoch`, `end_epoch` and the status
- `summary.tsv`, `localday.tsv`, `naive.tsv`, `ingest.tsv`, `events.tsv`, `runs.jsonl`: section 2
- `env.txt`: date, commit, host time zone, Node's ICU and tz data versions, ClickHouse's version, server time zone and tz data version
- `charts/`: from `make w11-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Builds the services (`pnpm ... build`), migrates the test databases (`make migrate-test ch-migrate-test`), creates and deletes throw-away Kafka topics, starts and stops its own processor and sink; rows go to the test databases only (a few thousand per repeat, in partitions from March 2026 to January 2027).

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W11 - Time pitfalls.json](../../../../infra/observability/dashboards/stage-4/W11%20-%20Time%20pitfalls.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

The verdict is in the TSV files, not in Grafana. Use the dashboard to check that each repeat (a line of `runs.tsv`) went through cleanly:
1. Row 1: one burst of about 2,330 events and 7 times as many window assignments; the watermark climbing from March 2026 to January 2027.
2. Row 2: windows fired and emitted in bursts, open windows back to 0.
3. Row 4: no late events, no side output, no decode errors, no duplicates.
