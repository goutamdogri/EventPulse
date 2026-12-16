# W13 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I built the Stage 4 stream processor myself. W13 asks what adopting a mature engine instead would have given me: less code, more throughput, faster recovery, and at what operational price. I implement the 1-minute tumbling aggregate with late-data handling in Kafka Streams and run it on the same events as my processor, with the same crash and restart tests. I want to measure:
- lines of code for the same behaviour;
- throughput on a backlog, and the time until every window is final;
- CPU and memory per engine;
- correctness: late drops and windows that differ between the engines;
- recovery after a SIGKILL, duplicates in the output, and restore of the state from its changelog.

With the numbers I can argue the build-vs-adopt trade-off concretely: what my code costs per event and per line compared with a library, where the library behaves differently (stream time vs watermark), and what running a JVM with RocksDB and internal topics adds to operations.

## Hypothesis

- **Less code.** The Kafka Streams topology is about a tenth of my windowing engine and a small fraction of the whole processor.
- **Better throughput.** Kafka Streams drains the same backlog faster than my Node processor, at a lower CPU cost per event, but with more memory.
- **Recovery is comparable.** Both restarts are dominated by the consumer group's session timeout. At-least-once Kafka Streams repeats output after a crash; exactly-once does not; my processor repeats too, but the replace semantics hide it.
- **The same late-data behaviour on a well-mixed stream, different on a backlog**, because Kafka Streams measures lateness against a stream time that jumps ahead through the repartition topic.

## Predictions (written before the run)

### Numbers used below

| Item | Value |
|---|---|
| Backlog | 300,000 events over 3 h, 3 source partitions, 4 types; about 28 events/s of event time |
| Late events | 2 % = about 6,000, moved back by U(10 s, 600 s) |
| Windows per backlog | 4 types x 180 minutes = 720 |
| Lateness | custom: accepted while (max seen - 10 s) < end + 120 s, so lateness < 130 s; Kafka Streams: grace 130 s |
| Commit | Kafka Streams at-least-once 30 s, exactly-once v2 100 ms; custom checkpoint 5 s / 50,000 events |
| Session timeout | 10 s for both |
| Kafka Streams `max.poll.records` | 1,000 = about 107 s of event time of one source partition (9.3 events/s each) |

### 1. Code size (`loc.tsv`)

- Custom windowing engine about 940 code lines, the processor service about 1,670 (together about 2,610; counted at the time of writing with the same rule as run.sh).
- Kafka Streams topology about 96 code lines, the whole Main.java about 290 (with metrics and HTTP).
- So the topology is about 10x smaller than the windowing engine and about 27x smaller than everything; but the custom count includes three window specs, dedup, early emits, side output, Postgres checkpoints and backfill that the topology does not have.

### 2. Throughput and cost (phase A, median of 3)

| Column | custom | ks-alos | ks-eos |
|---|---|---|---|
| `eps` | 15,000 - 40,000 | 40,000 - 120,000 | 0.6 - 0.9 x ks-alos |
| `drain_s` (with the start-up) | 10 - 25 | 5 - 12 | 6 - 15 |
| `e2e_s` - `drain_s` | 1 - 3 (sink and ClickHouse) | under 1 | under 1 (one transaction) |
| `cpu_ms_per_1k` | 30 - 60 | 10 - 30 | 15 - 40 |
| `rss_mb_peak` | 150 - 350 | 300 - 650 | 300 - 650 |

The custom engine does more per event (seven window assignments for 1m, 1h and 5m_s1m, plus dedup), the Kafka Streams app parses the JSON twice and writes every record once more to the repartition topic.

### 3. Late data and correctness (phase A)

- With 6,000 late events spread over 720 windows nearly every window loses at least one event, so `win_equal` (against ALL produced events) is close to 0 for every engine, `win_missing` 0, `win_over` 0.
- Custom: drops the late events with lateness over about 130 s: 6,000 x (600 - 130) / 590 = about **4,800** (`dropped_a` 4,600 to 5,000).
- Kafka Streams: the same 4,800 plus the events made late by repartition skew. If a source task runs on average 30 to 60 s of event time ahead of the others while the backlog drains, the effective grace shrinks to 70 to 100 s and `dropped_a` becomes 5,000 to 5,400, so **0 to 600 more than custom**.
- `diff_vs_custom_windows`: 0 to 400 windows, each off by a few events, `diff_vs_custom_events` 0 to 600.
- ks-alos and ks-eos drop about the same.

### 4. Crash and restart (phase B)

- `restart_ready_s`: about the session timeout plus start-up. Custom 10 to 14 s; Kafka Streams 11 to 18 s (JVM start, and ks-eos restores its state from the changelog after an unclean shutdown).
- `dup_records_b`: ks-alos about **360** (300 to 400): the crash comes a few seconds after the start, before the first 30 s commit, so all of B is processed again and every window already emitted (about half) is emitted again. ks-eos **0**.
- `counted_b`, `dropped_b`: like phase A for each engine; `diff_vs_custom_windows_b` like `diff_vs_custom_windows`.

### 5. State and restore (phase C)

- `internal_topics`: 3 (repartition, window store changelog, suppress changelog).
- `changelog_records`: thousands (ks-alos 2,000 to 6,000; ks-eos more, up to about 15,000, because the cache flushes every 100 ms).
- `restored_records` about equal to `changelog_records`; `state_dir_mb` 1 to 30.
- `restore_ready_s`: Kafka Streams 4 to 9 s (JVM, join, restore under 1 s); custom 2 to 5 s (Node start, join, read the checkpoint from Postgres).

### What I expect NOT to change

- Bad records and dead letters: 0 for both engines.
- Every window of the range present in the output of every engine (`win_missing` = 0).
- The same counts in every repeat for the same engine (the events are the same), except the times.

## Setup (planned)

| Item | Value |
| ---- | ----- |
| Custom | services/processor (`EARLY_EMIT=false`, checkpoints on, `IDLE_TIMEOUT_MS` = 1 day) + the agg sink into Path B, from tests/stream/src/pipeline.ts, on :8042 |
| Kafka Streams | loadtests/k6/stage-4/W13/kstreams (Kafka Streams 4.0.0, 1 stream thread, `-Xmx512m`, grace 130 s) on :8040 |
| Input | 2 backlogs of 300,000 events, 2 % late by 10-600 s, 3 partitions, plus closing events |
| Sysctls | none changed |
| Matrix | 3 repeats x 3 engines, rotated, about 22 min |
| Dashboard | [W13 - Custom vs Kafka Streams.json](../../../../infra/observability/dashboards/stage-4/W13%20-%20Custom%20vs%20Kafka%20Streams.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, ports, Java and Maven, writes `env.txt` and `loc.tsv`, builds both engines and migrates.
2. Per run: topics, backlog A with the engine stopped, start and drain, compare; stop, backlog B, start, SIGKILL at half, restart, drain, compare; stop, (Kafka Streams: delete the state directory), restart; stop and clean up.
3. I will quote medians of the 3 repeats per engine for the times, rates, CPU and memory, and the counts per run (they should repeat exactly).
4. Criteria for discarding a run, decided now:
   - status `ERROR` (a phase timed out or an engine failed to start).
   - bad records or dead letters above 0 (panel 4.2).
   - `win_missing` above 0 (an engine never emitted a window: a closing-event problem, not a result).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
