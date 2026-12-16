# W5 Learnings: cardinality, state, and why key design depends on it

**Cardinality** is the number of distinct values a column (or a combination of columns) takes. "Event type" usually has a handful of values (click, view, purchase), "event id" has as many values as there are events. Almost every cost in an analytics pipeline grows with the number of distinct **keys**, not with the number of events: the processor keeps one aggregate per key and window, ClickHouse keeps one hash-table entry per group in a GROUP BY, and a sort key only helps if its leading columns split the data into big, ordered chunks. W5 shows what happens when a column that is supposed to be small (`type`) suddenly has millions of values, for example because a client puts a user id or a URL in it.

What happens, step by step:

1. Each event belongs to one 1m window, one 1h window and five overlapping 5m windows (the sliding window `5m_s1m`), for its (tenant, type). The processor keeps one **state entry** per (tenant, type, window spec, window start).
2. With 100 types, the same few hundred entries are updated over and over. With a million types, almost every event creates new entries: state grows with distinct keys, up to events x 7.
3. Every entry costs memory (a few hundred bytes in a JavaScript map), is written into **every checkpoint** (the whole state is serialized every 5 s), and produces its own **output records** (early updates and a final record per window).
4. `PROCESSOR_MAX_KEYS_PER_PARTITION` caps the entries. Once the cap is reached, an event that needs a **new** entry is not counted in that window: it goes to the side output with reason `state_limit`, and Path B undercounts.
5. In ClickHouse, a `LowCardinality(String)` column stores a dictionary of the distinct values plus a small number per row. With a few values that is tiny and fast. With millions of values the dictionary is as big as the column itself, plus the numbers.
6. The sort key `(tenant_id, type, occurred_at, ...)` keeps each type's rows ordered by time. With few types, a time-range query skips most of each type's rows. With millions of types each type has only a handful of rows, so every block of rows contains the whole time range and nothing can be skipped.

See also: [W4 Learnings](../W4/Learnings.md) for windows, watermarks and what keeps state alive, [W1 Learnings](../W1/Learnings.md) for ClickHouse granules and sort keys, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Key cardinality vs event volume

Two streams of 5,000 events per second can cost completely different amounts. If all events have one of 100 types, the processor updates 100 keys per window. If every event has its own type, it creates 5,000 new keys per second per window spec. Volume decides CPU per event; cardinality decides memory, checkpoint size and output.

### Distinct values in a sample

If you draw n values uniformly from a pool of C, you see on average C x (1 - e^(-n/C)) distinct ones. Example: 50,000 events per minute from a pool of 1,000,000 types give 1,000,000 x (1 - e^(-0.05)) ≈ 48,800 distinct types in that minute; from a pool of 100 they give all 100. This is how the predictions turn a pool size into a number of keys per window.

### How many windows a key keeps

A window stays in state from its first event until the watermark passes its end plus the allowed lateness (2 min) plus the out-of-orderness (10 s). So a key has about 3 to 4 live 1m windows, 7 to 8 live 5m_s1m windows (5 still open + the ones kept for lateness) and 1 to 2 live 1h windows. The sliding window is the most expensive one: an event updates 5 of its windows, and they live the longest.

### State bound and the state_limit side output

A safety cap on the number of entries per source partition. It does not drop the processor's memory once it is reached; it stops it from growing. Existing entries keep updating; only **new** entries are refused. That has two effects worth knowing:
- The undercount is not random: windows that are opened late (new minutes, new types) are the ones refused, while old windows keep their slots until they are evicted.
- Refused events are not lost: they go to the side output (`events.late` with reason `state_limit`), so they can be counted or replayed later, but the aggregate tables do not include them.

### Output amplification

The processor publishes one record per window key, not per event: at most one early update per window per second, then a final record. With few keys many events collapse into one record. With many keys every event produces its own records in 7 windows. Example: 5,000 events/s over 100 types give about 700 early records per second (100 types x 7 windows), about 0.15 per event. Over 1,000,000 types they give up to 35,000, about 7 per event, plus the finals. Each record is a Kafka message and a ClickHouse row in `agg_*`.

### Whole-state checkpoints

The checkpoint serializes the whole partition state (window entries, the dedup index, pending emits) into one JSON document, gzips it and writes it to Postgres, every 5 s. Both serializing and gzip run on the processor's single JavaScript thread. A state of a few thousand entries costs milliseconds. A state of a million entries is a document of a hundred-odd MB and can take seconds, during which the processor reads nothing. ADR 0012 named this as the limit to revisit: incremental checkpoints (a changelog of changed entries) cost only what changed.

### LowCardinality(String)

A ClickHouse column type that stores each distinct string once in a dictionary and, per row, the position in that dictionary (1, 2 or 4 bytes). GROUP BY and filters can work on the small numbers instead of the strings. ClickHouse's own guidance is that it pays off below roughly 10,000 distinct values. Above that, the dictionary is about as big as the plain strings, the per-row numbers come on top, and building the dictionaries during inserts and merges costs memory and time.

### Sort key, granules and pruning

ClickHouse stores rows sorted by the sort key, in **granules** of 8,192 rows, and keeps the first key of each granule in memory (the primary index). A query can skip a granule only if the index shows that the granule cannot contain matching rows. With the key `(tenant_id, type, occurred_at)`:
- Few types: each type has long runs of rows ordered by time, so a query for "the last hour" skips the granules of the other hours inside each type.
- Millions of types: a granule holds hundreds of different types, each with rows from the whole day. No granule can be excluded by time, so the query reads everything of the tenant for that day.
Putting a coarse time bucket before the type, `(tenant_id, toStartOfHour(occurred_at), type, ...)`, restores the time pruning whatever the cardinality, but now a query for one type over a week has to look into every hour.

### Aggregation memory

A GROUP BY keeps one entry per group in a hash table, and `uniqExact` keeps every distinct value. So the memory of such queries grows with the cardinality of the grouped column, not with the number of rows read. With 6 million distinct types, `uniqExact(type)` alone needs hundreds of MB.

### Merges and parts

Each INSERT block becomes a new **part** per partition. Background merges combine parts into bigger ones. Merging re-sorts and rewrites every column; for a LowCardinality column it also rebuilds the dictionaries. More distinct values = bigger dictionaries to merge = more memory and time per merge.

## Signals and what they mean

- **State entries** (gauge, per spec): should plateau at a value set by distinct keys x live windows. A line that keeps climbing means windows are not evicted (or the 1h window is still filling); a flat line exactly at the bound means the bound is refusing.
- **State bytes estimate vs heap used**: the estimate counts keys plus a fixed overhead per entry. Heap above it shows what JavaScript objects really cost; heap far below it would mean the estimate is too generous.
- **Key-bound rejections** (counter, per spec): 0 until the bound is reached, then a steady rate.
- **Records emitted vs events in**: their ratio is the output amplification.
- **Checkpoint size and time**: size grows with entries; time above about 1 s means the processor spends a big share of each 5 s interval not reading.
- **Consumer lag**: flat near 0 = keeping up. Growing = the work per event (state, emits, checkpoints) is more than the processor can do at this rate.
- **Event-loop lag p99**: spikes every 5 s point at the checkpoint.
- **ClickHouse query_log `read_rows`**: how much a query actually read. Close to the tenant's rows of the range = the sort key did not prune.
- **ClickHouse query_log `memory_usage`**: the peak memory of one query; grows with distinct groups.
- **part_log merges**: count, duration, bytes and peak memory per merge.

## Pitfalls

- **The 1h window is still filling at the end of a run.** The run covers 20 minutes of event time, so the 1h window's entries only show the keys of those 20 minutes. The plateau of the 1m and 5m windows is reached; the 1h one is not.
- **The dedup index is part of the memory and of the checkpoint at every level.** It holds one id per event (600,000 at the end of a run) whatever the cardinality, so it sets a baseline under every level. Comparing levels means looking at the difference.
- **Undercount is not a bug report.** With the bound reached, Path B is lower than the reference by design. The question is how much, which windows, and whether the side output accounts for it.
- **Heap is sampled once per second.** Garbage collection makes heap and RSS saw-tooth; a peak may fall between samples.
- **A blocked event loop can also hide the processor's metrics.** While a big checkpoint runs, the processor cannot answer `/metrics`, so samples go missing exactly when things are worst.
- **ClickHouse caches.** The query runs are warm (mark cache, page cache). Cold numbers would be slower everywhere, and more so for the variants that read more.
- **Table size matters for pruning.** With 10M rows, pruning by time inside each type only shows if each type has several granules per day; that is why the ClickHouse tables have one tenant. With more tenants (fewer rows per tenant) every variant reads its few granules and the differences shrink.
- **10M types drawn into 10M rows are not 10M distinct.** About 6.3M are distinct, and one type has on average one row: such a column is close to an id, which is the extreme case on purpose.
