# W13 Learnings: build or adopt a stream processor

In Stage 4 I built the event-time stream processor myself: window assignment, watermarks, allowed lateness, emission, checkpoints to Postgres, replay with deterministic versions. The usual alternative is to adopt an engine that already does all of this, like **Kafka Streams** (a Java library that runs inside my own process and keeps its state in RocksDB plus Kafka topics) or **Apache Flink** (a separate cluster with a job manager, task managers and a checkpoint store). W13 implements the same 1-minute tumbling aggregate with late-data handling in Kafka Streams, feeds it the same events as my processor, and compares code size, throughput, crash recovery, state behaviour and how much there is to operate.

Kafka Streams was picked over Flink for the time box: it is a library, so it needs no cluster, it reads and writes the same Kafka, and its windowed aggregation maps one to one onto mine.

What happens to one event in each engine:

1. **Custom.** The processor's lane for the source partition decodes the JSON, assigns the event to its windows (1m, 1h, 5m_s1m), merges it into in-memory state, and advances the lane's watermark (max event time - 10 s). When the watermark passes a window's end, the window is emitted as a final record with a version; a late event within 120 s updates it and emits a higher version; later than that it goes to the side output. Every 5 s the lane's state, offset and watermark go to Postgres in one transaction.
2. **Kafka Streams.** The source task reads the record and the timestamp extractor takes `occurred_at` as its time. Re-keying to `tenant|type` sends it through a **repartition topic**; the task owning that key adds it to the window in the **RocksDB window store**, and every flush of the store's cache also writes the window to its **changelog topic**. A record whose window ended more than the grace (130 s) before the task's **stream time** (the highest timestamp it has seen) is dropped. **suppress** keeps each window in a buffer (with its own changelog) until stream time passes end + grace, then emits it once. Offsets, changelogs and output are committed every 30 s (at-least-once) or every 100 ms inside a Kafka transaction (exactly-once v2).

See also: [W2 Learnings](../W2/Learnings.md) (checkpoints and recovery), [W3 Learnings](../W3/Learnings.md) (watermarks and lateness), [W12 Learnings](../W12/Learnings.md) (replay safety), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Library vs cluster

Kafka Streams is a jar: scaling is starting more copies of my app, and Kafka does the coordination (consumer groups, internal topics). Flink is a runtime of its own: jobs are submitted to a cluster that schedules them, and the state backend and checkpoint storage (S3, HDFS) are separate systems to run.

### Stream time vs watermark

Kafka Streams has no global watermark. Each task's stream time is the maximum timestamp it has processed, and the grace period is measured against it. My processor's watermark is per source partition, with a fixed out-of-orderness subtracted. The two behave the same on a well-mixed stream and differently when one input runs ahead of another.

### Repartition skew

After re-keying, the records of several source partitions are interleaved in the repartition topic in the order the source tasks happened to write them. While a backlog is drained, a source task can be a whole fetch (hundreds of records, minutes of event time) ahead of another, so the downstream stream time jumps ahead and records of the slower partition look late. Grace has to cover the skew as well as the real lateness.

### State backend and changelog

The window store lives in RocksDB on local disk; the changelog topic is its durable copy. A restart on the same disk reads only the changelog tail after its local checkpoint; a new machine, or exactly-once after a crash, reads the whole changelog back. Restore time grows with the changelog, not with the input.

### At-least-once vs exactly-once v2

At-least-once commits every 30 s: after a crash everything since the last commit is processed and **emitted again**. Exactly-once v2 wraps output, changelogs and offsets in one transaction every 100 ms; a crash aborts the open transaction, so a `read_committed` consumer never sees a duplicate. The price is a transaction per commit and output that becomes visible only at commit.

### Lines of code vs scope

The custom processor's code is not only the window: it also has three window specs, dedup, early emits, side output, dead letters, Avro output, Postgres checkpoints, backfill and debug endpoints. The fair comparison is the topology against the windowing engine, and the rest against what Kafka Streams brings for free or does not do.

## Signals and what they mean

- **eps, drain_s, e2e_s**: throughput on the same backlog, and how long until every window is final downstream.
- **cpu_ms_per_1k, rss_mb_peak**: cost per event, memory of Node vs the JVM.
- **dropped_a, diff_vs_custom_windows**: how many late events each engine discarded, and how many windows end up different between the engines.
- **restart_ready_s, crash_drain_s**: recovery after SIGKILL (both wait for the session timeout of the dead member).
- **dup_records_b**: output records repeated after the crash (at-least-once).
- **restore_ready_s, restored_records, changelog_records, state_dir_mb**: what the state backend costs to bring back.
- **loc.tsv**: code to write and maintain.

## Pitfalls

- **Finals in Kafka Streams need `suppress`.** Without it every update of a window is emitted (one per cache flush).
- **Grace must cover catch-up skew, not only real lateness.** A backlog drain through a repartition topic drops events that a live stream would accept.
- **At-least-once output repeats after a crash.** A downstream that adds would double count (W12); mine replaces, so it would not.
- **Exactly-once only protects `read_committed` readers** and only Kafka-to-Kafka; writing to ClickHouse still needs idempotent inserts.
- **Changelog retention for window stores is window size + grace + 1 day by default**: old windows stay in the changelog and are restored too.
- **A new runtime is new operations**: JVM heap and GC, RocksDB memory outside the heap, internal topics to create, secure and clean up, application id resets (`kafka-streams-application-reset`) for reprocessing.
