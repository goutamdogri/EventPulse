# W12 Learnings: reprocessing is safe only if writes replace instead of add

Sooner or later every stream system has to compute something again: a bug in the aggregation is fixed, a sink lost rows, a new window is added, or an outage left a hole. With Kafka keeping the input, "again" is easy to start: reset a consumer group's offsets, or run a second consumer from an earlier position, and the same records flow through once more. Whether the result is right depends entirely on how the output is written. If each output record **replaces** the previous value for its key (a deterministic key plus a version, and the store keeps one row per key), writing the same record twice leaves the same state. Reprocessing is then **idempotent**. If each output record is **added** to what is there (a counter increment, a sum table, a view that counts inserted rows), writing it twice counts it twice, and reprocessing doubles the result. W12 replays a day of data into both kinds of design and measures the difference, the time it takes, and what the live traffic notices.

What happens in a backfill, step by step:

1. The backfill tool starts a temporary processor in its own consumer group, positioned (via `offsetsForTimes`) at the records of the start of the range.
2. It rebuilds the windows of the range from the raw events, with the same window logic as the live processor.
3. It publishes only the windows that start in the range, with the **same key** (tenant, type, window, source partition) and the **same version** as the live processor produced.
4. The agg sink inserts them into `ReplacingMergeTree(version)` tables. Until a merge there are two rows per key, but reads with `FINAL` (or `argMax` by version) see one, and it is identical.
5. A consumer that adds instead of replacing (here: a SummingMergeTree fed by a view on `agg_1m`) receives the same rows and adds them on top: the day counts twice.
6. The live processor never notices: it runs in its own group and process and keeps reading the live records.

And in a raw replay (an offset reset of the raw sink):

1. The raw rows of the day are inserted into `events_raw` again, cut into different batches, so their dedup tokens are new and nothing is dropped.
2. `events_raw` is a ReplacingMergeTree keyed on the event, so `FINAL` still sees each event once; merges remove the copies later.
3. Path A's materialized views run on every inserted block and add to their aggregates: Path A counts the day twice, and no merge fixes it.

See also: [W8 Learnings](../W8/Learnings.md) for duplicates and dedup tokens, [W2 Learnings](../W2/Learnings.md) for checkpoints and recovery, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Idempotent write

An operation that gives the same state whether it is applied once or many times. "Set window X of key K to 57, version 3" is idempotent; "add 57 to window X" is not.

### Deterministic key and version

For replacement to work, a replay must produce exactly the same key for the same window, and a version that orders the emissions of one key (the final one highest). Then the store can keep the highest version per key, and a replayed final has the same version as the stored one.

### ReplacingMergeTree(version) and FINAL

Keeps one row per sort key, the one with the highest version, at merge time. Reads with `FINAL` apply the same rule at query time, so a replay is invisible to readers even before the merge.

### Additive sinks

Counters, `SummingMergeTree`, `AggregatingMergeTree` with `countState`, or a view that counts inserted rows: anything where a second write of the same thing increases the result. They are correct only with exactly-once delivery of each increment, which a replay breaks on purpose.

### Backfill vs full reprocess

A backfill rebuilds a time range next to the live pipeline and publishes only that range. A full reprocess resets the processor itself to the start of the log. Both rely on the same replace semantics; the backfill also keeps live traffic untouched.

### Impact on live traffic

A replay competes for CPU, Kafka reads, sink capacity and ClickHouse inserts. Running it in a separate group and process isolates its progress, but not the shared resources: the live freshness is the number to watch.

## Signals and what they mean

- **b_identical_after_backfill = 1**: every Path B row the same key, version and counts: the replay replaced itself.
- **add_day_after_backfill = 2 x the day**: the additive design counted the replay.
- **a_day_after_replay = 2 x the day, raw_final_day = the day**: the raw replay doubled Path A; the raw table's FINAL hid it.
- **backfill_rows_written**: how many Path B rows the backfill re-sent (one per key of the day).
- **backfill_s, raw_replay_s**: time to reprocess a day.
- **live_fresh_s and live_proc_lag during a replay vs the baseline**: what the live traffic noticed.

## Pitfalls

- **Never backfill Path A by re-inserting raw events.** The views count every inserted block; rebuild their tables from `events_raw FINAL` instead.
- **"At-least-once plus additive" is "sometimes doubled".** Every retry and replay of an additive sink must be deduplicated somewhere upstream, or the numbers drift.
- **Early emits break additive consumers even without a replay.** With early results, a window is emitted several times; only replacement keeps the last one.
- **Until a merge, rows are doubled on disk.** Reads must use `FINAL` or `argMax`; a plain `sum(cnt)` over Path B would double too.
- **A replay with the same batch boundaries looks safe and is not reliable.** Token deduplication only catches identical blocks within the deduplication window; a replay must not depend on it.
- **The live tenant is not the only consumer of resources.** A replay as fast as possible can still delay live results through the shared sink and ClickHouse.
