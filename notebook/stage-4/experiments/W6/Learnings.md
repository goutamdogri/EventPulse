# W6 Learnings: parts, merges, and why the sink batches

In Postgres, inserting one row is a small change to a page. In ClickHouse, **every INSERT writes a new, immutable piece of the table on disk**, called a part: one directory per partition it touches, with a file (or section) per column, the sorted rows, a sparse index and marks. Background **merges** later combine small parts into bigger ones. That design makes big inserts and big scans very fast, but it means the cost of an INSERT is per statement, not per row. A thousand one-row inserts make a thousand parts; one thousand-row insert makes one. W6 measures what that costs and where the limits are, and it is the reason the sink collects rows into batches by size **and** by time.

What happens, step by step:

1. An INSERT arrives. ClickHouse sorts its rows by the sort key, splits them by partition (one day per partition for `events_raw`), and writes one new part per partition.
2. The new part is visible to queries at once. A query has to open every active part of the partitions it reads: more parts = more files, more index lookups, more small reads.
3. Background merges pick groups of parts of the same partition and write one bigger part from them. The old parts become inactive and are deleted later. Merging is real work: every row is read and written again, and with tiny parts the same rows are rewritten many times as they grow from part to part.
4. If inserts make parts faster than merges remove them, the count in one partition grows. Above `parts_to_delay_insert` ClickHouse makes each new INSERT sleep (up to `max_delay_to_insert`), to give merges time. Above `parts_to_throw_insert` it refuses the INSERT with `TOO_MANY_PARTS` (error 252).
5. The sink avoids this by buffering rows per Kafka partition and flushing a batch when it reaches `CH_BATCH_MAX_ROWS` or when its oldest row is `CH_FLUSH_INTERVAL_MS` old, whichever comes first. Bigger batches = fewer parts, but rows wait longer before they can be queried.
6. **Asynchronous inserts** (`async_insert=1`) move the batching into ClickHouse: it collects many small INSERTs in a buffer and writes them as one part. With `wait_for_async_insert=1` each INSERT returns only after its buffer was written.

See also: [W1 Learnings](../W1/Learnings.md) for parts, granules and the sort key, [W5 Learnings](../W5/Learnings.md) for merges and LowCardinality, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Part

An immutable, sorted piece of one partition of a MergeTree table, written by one INSERT (or by one merge). Its name encodes the partition and the range of block numbers it covers, for example `20261216_1_1_0` (a fresh insert) or `20261216_1_57_3` (a merge of blocks 1 to 57, merge level 3). `system.parts` lists them; `active = 1` are the ones queries read.

### Merge and write amplification

A merge reads several parts and writes one. Merges are picked so that parts of similar size are merged together, so a row written in a one-row part may be rewritten many times: into a part of 10 rows, then 100, then 1,000... Each level rewrites it once more. That repeated rewriting is **write amplification**: with tiny inserts ClickHouse writes each row to disk many times instead of once or twice.

### parts_to_delay_insert and parts_to_throw_insert

Per-table MergeTree settings, counted **per partition**:
- `parts_to_delay_insert`: above this many active parts in one partition, every INSERT is slowed down, more the closer the count is to the throw limit, up to `max_delay_to_insert` seconds.
- `parts_to_throw_insert`: above this many, the INSERT fails with `TOO_MANY_PARTS`.

Recent ClickHouse versions use 1,000 and 3,000; older ones used 150 and 300. The values of the server in use are in `ch_settings.tsv`. The delay exists so that the throw limit is rarely reached: a client that waits for each insert is automatically slowed down to the speed of merges.

### Batching by size and by time

The sink flushes a partition's buffer at whichever limit comes first:
- **Size** (`CH_BATCH_MAX_ROWS`, default 10,000): caps the part size and the memory of a batch. At low traffic it is never reached.
- **Time** (`CH_FLUSH_INTERVAL_MS`, default 1,000): caps how stale the data in ClickHouse can be. At high traffic it is never reached.
Example: 667 events per second on one partition with the defaults: 10,000 rows would take 15 s, so the 1 s timer cuts first and each INSERT has about 667 rows, 1 part per second per partition.

### Freshness

The time from the API receiving an event to the row being queryable (`ep_ch_sink_ingest_to_stored_seconds`). Batching makes it at least the time a row waits in the buffer: on average about half the flush interval, at worst all of it, plus the insert itself. That is the trade-off of W6: bigger batches protect ClickHouse and make the dashboard staler.

### Asynchronous inserts

`async_insert=1` makes ClickHouse put an INSERT's rows into an in-memory buffer (one per table and insert shape) and write the buffer as one part when it is big enough (`async_insert_max_data_size`) or old enough (the busy timeout, adaptive in recent versions). It is meant for **many clients each sending small inserts** (devices, many app servers), which cannot batch themselves.
- `wait_for_async_insert=1`: the INSERT returns after the buffer was written, so the client knows the rows are stored. Each INSERT then takes about the buffer's timeout.
- `wait_for_async_insert=0`: returns at once, but the client does not learn about failures.
A single writer that sends one row and waits for it, then the next, gains nothing: it waits a whole timeout for each row.

### Sequential writer vs concurrent writers

The sink handles each Kafka partition in order: the next batch of a partition starts after the previous one was stored (the offsets are committed in order). So the sink's insert rate is at most (partitions in parallel) / (insert round trip). With one row per batch and a 5 ms round trip that is 200 rows per second per partition, far below the traffic. Concurrent clients (the burst phase) are not limited this way, and they are the case that can overwhelm merges.

### Cost of many parts for queries

A query opens each active part of the partitions it reads: it reads its index and marks, then the granules it needs. With a few big parts that overhead is negligible. With hundreds of tiny parts it dominates: the same rows, split into many files, take longer to read.

## Signals and what they mean

- **Active parts per partition** (`system.parts`, `MaxPartCountForPartition`): stable low = merges keep up; climbing = inserts make parts faster than merges remove them. Compare with the thresholds.
- **New parts per second vs merges**: new parts per second equal to inserts per second (sync), far fewer than inserts (async).
- **DelayedInserts / RejectedInserts**: ClickHouse pushing back. The first slows clients, the second is an error.
- **Rows per batch and flush reason**: which limit is in charge. Flushes by `rows` = traffic is high for the size; by `time` = the interval cuts.
- **Insert duration**: grows with batch size (more data) but only slowly; grows a lot when inserts are delayed or wait for an async buffer.
- **Sink lag**: flat = keeping up; rising in a straight line = the sink stores fewer rows per second than arrive.
- **Freshness p50 / p99**: about half / all of the time a batch takes to fill or to time out.
- **Probe query time**: grows with the number of parts it opens.

## Pitfalls

- **Thresholds depend on the version.** Predictions and conclusions about "too many parts" must use the values from `ch_settings.tsv`, not numbers from older blog posts.
- **Parts are counted per partition.** An insert touching 7 day partitions makes 7 parts. W6's events are all from the same day, so each insert makes one part.
- **The run's table has no materialized views.** Inserting into the real `events_raw` also writes into the Path A views (one more part per view per insert), so the real table would get more parts per insert than this one.
- **A sink that cannot keep up hides its parts problem.** With one row per insert, the sink is slowed by its own round trips before ClickHouse has to slow it; the bursts are there to show what concurrent tiny inserts do.
- **Dedup tokens with async inserts.** The sink sends `insert_deduplication_token`; asynchronous inserts handle deduplication differently (`async_insert_deduplicate`), so the exactly-once argument of the sink's design is about synchronous inserts.
- **Histogram quantiles are bucket bounds.** Insert time and freshness p50 / p99 from the sink's histograms are the upper bound of the bucket the quantile falls in, not exact values.
- **Server-wide ClickHouse metrics.** The Prometheus panels count everything ClickHouse does, including the bench's own sampling queries; the per-table numbers come from the system tables.
