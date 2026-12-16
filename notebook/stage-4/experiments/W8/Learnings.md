# W8 Learnings: duplicates are stopped in layers, and each layer has a hole

In a system with at-least-once delivery the same event can reach ClickHouse more than once: the sink retries a batch after a timeout, a consumer restarts and re-reads from its last committed offset, the producer sends an event twice. ClickHouse has no unique constraint: an `INSERT` of a row whose key already exists simply adds a second row. EventPulse relies on three layers to make that harmless, and each catches only some cases:

1. **Insert deduplication** drops an insert whose block ClickHouse has already seen. It is cheap and immediate, but it works only for an identical block (the same token, or the same bytes), and only within a window of recent blocks.
2. **ReplacingMergeTree** keeps one row per sort key, but only when the parts holding the copies are merged, which happens in the background at no guaranteed time. Until then a query sees both copies unless it asks for `FINAL`.
3. **The processor's dedup index** (Path B) drops a repeated `event_id` before it is counted, within its horizon.

Path A (materialized views) has none of the layers of its own: a view runs on every block that gets written into `events_raw` and adds to an aggregate that never shrinks. Whatever gets past layer 1 is counted twice in Path A forever.

What happens to a duplicate, step by step:

1. The sink sends a batch with `insert_deduplication_token = <topic-partition-offset range>`. ClickHouse turns the token (or, with no token, a hash of the block's data) into a block id per partition and looks it up in the table's deduplication log (the last `non_replicated_deduplication_window` ids).
2. Found: the block is not written and `DuplicatedInsertedBlocks` grows. The materialized views are not run for it either.
3. Not found: the block becomes a new part, and every materialized view on the table runs on it and writes its own block into its target table. With `deduplicate_blocks_in_dependent_materialized_views = 1` the view's block gets its own id, derived from the source's, and is checked against the target table's log.
4. Later a background merge combines parts. A ReplacingMergeTree keeps, per sort key, the row with the largest `inserted_at`; a plain MergeTree keeps everything.
5. A query without `FINAL` reads the parts as they are. `FINAL` merges the rows of every part at read time, so it always answers as if fully merged, at extra CPU and memory.

See also: [W1 Learnings](../W1/Learnings.md) for parts and merges, [W6 Learnings](../W6/Learnings.md) for what many small inserts do, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Insert deduplication (block deduplication)

ClickHouse remembers the ids of the last N inserted blocks of a table (`non_replicated_deduplication_window` for a non-replicated MergeTree, default 0 = off; `replicated_deduplication_window` for a replicated one). A new block with a known id is dropped silently: the `INSERT` succeeds but writes 0 rows. It exists to make a retried insert safe, not to remove duplicate rows in general.

### insert_deduplication_token

A string the client sends with the insert, used in place of the data hash. The sink derives it from the Kafka offsets of the batch, so a retry of the same batch gets the same token even though `inserted_at DEFAULT now64()` gives its rows different bytes. With no token, the hash is over the data, and a retry with a different `inserted_at` looks like a new block.

### Why a replay is not caught

The id is per block. When the same rows come back cut into different batches (a restart re-reading from an older offset, a different batch size), every block is new to ClickHouse, so all of them are written. Insert deduplication catches retries, not replays.

### The window

Only the last N block ids are remembered. A retry that comes after more than N other inserts is not recognised. With window 0 nothing is remembered.

### deduplicate_blocks_in_dependent_materialized_views

Whether a view's output block is checked against its target table's deduplication log. It matters when the source block was written but the view's block was not (a failure in the middle of an insert), and when the source table does not deduplicate but the view's target does.

### ReplacingMergeTree and FINAL

`ReplacingMergeTree(ver)` collapses rows with the same sort key into the one with the largest `ver`, **during merges**. Nothing forces a merge to happen soon, and merges never cross partitions. `FINAL` performs the collapse at read time, so the answer is right whatever the merge state, but the query has to read all parts of the range together and compare keys. `OPTIMIZE TABLE ... FINAL` forces the merge, by rewriting the whole table.

### Other ways to ignore duplicates at read time

`uniqExact(tenant_id, event_id)` counts distinct ids (exact, but holds every id in memory); `LIMIT 1 BY <key>` keeps one row per key after a sort. Both are usually more expensive than FINAL, which can use the table's own sort order.

### Path A cannot be cleaned afterwards

A materialized view sees inserted blocks, not merges. When a ReplacingMergeTree later removes a duplicate row from `events_raw`, the count the view already added stays in its AggregatingMergeTree. The only fix is to rebuild the view's table from `events_raw FINAL`.

## Signals and what they mean

- **DuplicatedInsertedBlocks**: blocks ClickHouse recognised and skipped. Non-zero = retries are happening and being caught.
- **written_rows = 0 for an INSERT** in `query_log`: the same thing, per query.
- **count() vs count() FINAL**: the difference is the duplicates still waiting for a merge.
- **count() FINAL vs uniqExact(event_id)**: equal for a ReplacingMergeTree keyed on the event (true duplicates have the same key).
- **Path A count vs the reference (`events_raw FINAL`)**: Path A above the reference = duplicates got past insert deduplication.
- **ep_processor_duplicates_total**: records Path B skipped as already seen.
- **FINAL p50 / memory vs the same query without FINAL**: the price of the correct answer on unmerged data.

## Pitfalls

- **A successful INSERT can write nothing.** A dropped duplicate returns OK; only `written_rows` and the profile event show it.
- **No token + a default column = no deduplication.** `inserted_at DEFAULT now64()` makes every retry a different block. The token is what makes the sink's retries safe.
- **Window 0 is the default.** A new non-replicated table deduplicates nothing unless the setting is given; `events_raw` sets 1000.
- **"Eventually merged" has no deadline.** Duplicates can stay visible for hours, and forever across partitions; a dashboard that reads without FINAL shows them.
- **OPTIMIZE FINAL is not a routine fix.** It rewrites whole partitions; on a big table it is expensive and blocks other merges.
- **The view counts what was inserted, not what is stored.** A row that ReplacingMergeTree removes later is still in Path A.
- **Plain MergeTree has no FINAL.** ClickHouse refuses it; duplicates in such a table are permanent.
