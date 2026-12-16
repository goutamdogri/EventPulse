# W10 Learnings: partition for lifecycle, not for speed

A ClickHouse table's `PARTITION BY` splits its data into separate groups of parts. Every part belongs to exactly one partition, and **merges never cross partitions**. A partition is the unit you can drop, detach, move or expire cheaply, as a metadata operation. It also gives a coarse filter: a query whose WHERE excludes a partition's key range never opens its parts. But the real speed tool is the sort key (W7), which works inside every part. So the partition key should be chosen for how data is removed and how late it arrives, and kept coarse enough that the part count stays low. W10 compares hour, day and month partitions for `events_raw` under a workload with late events.

What happens, step by step, when the sink inserts a batch:

1. ClickHouse splits the batch's rows by partition key value: **one new part per partition the batch touches**.
2. A batch of mostly current events plus a few late ones touches the current partition and every older partition a late event falls into. The finer the partitions, the more of them a few late events hit, and the smaller each new part is.
3. Background merges combine parts of the same partition. Many partitions with a few tiny parts each mean many tiny merges, and parts that stay unmerged for longer.
4. A query opens every part of every partition its filter does not exclude. More parts = more files, more primary indexes to search, more per-part overhead.
5. Removing old data: if the unit to remove is a whole partition, `DROP PARTITION` just deletes its directory. If it is a part of a partition (one day inside a month), ClickHouse has to rewrite the partition's parts without those rows (a mutation).

See also: [W6 Learnings](../W6/Learnings.md) for too many parts and merges, [W7 Learnings](../W7/Learnings.md) for the sort key and granules, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Partition

The group of parts with the same value of the partition key expression. Each has an id (here `2026112723`, `20261127` or `202611`) and its own parts on disk. ClickHouse keeps a min/max of the partition key per part, so a filter on `occurred_at` can skip partitions that cannot match.

### Part

An immutable piece of a table, sorted by the sort key, with its own primary index (W1). Each INSERT creates at least one part per partition it touches; merges replace several parts of one partition with one bigger part.

### Parts per insert

The number of partitions one batch touches. It multiplies everything per-part: files written, merges needed, metadata kept. With late data it grows with the partition granularity.

### Too many parts

ClickHouse slows inserts down (`parts_to_delay_insert`, default 1000) and then rejects them (`parts_to_throw_insert`, default 3000) when **one partition** has that many active parts. The total over all partitions has its own, much higher limit (`max_parts_in_total`, 100,000).

### Partition pruning vs the primary index

Pruning skips whole partitions by the partition key's range; the primary index skips granules inside each part by the sort key. With `ORDER BY (tenant_id, type, occurred_at, ...)` a time filter without a tenant cannot use the primary index (W7), so for those queries the partition is the only time filter, and coarse partitions mean scanning more.

### DROP PARTITION vs ALTER DELETE

`ALTER TABLE ... DROP PARTITION` removes a partition's parts at once: milliseconds, nothing rewritten. `ALTER TABLE ... DELETE WHERE` is a mutation: every affected part is read and written again without the deleted rows, so its cost is the size of the partition, not of what is deleted. TTL that removes whole partitions (`ttl_only_drop_parts`) is cheap for the same reason.

### Late data

Events whose event time is well behind the current time. They land in old partitions. With day partitions, a late event from yesterday creates a small part in yesterday's partition; with hour partitions, every late hour gets its own small part.

## Signals and what they mean

- **parts_per_insert** (part_log NewPart / inserts): partitions touched per batch.
- **MaxPartCountForPartition**: the closest partition to the too-many-parts limit; **TotalPartsOfMergeTreeTables**: the metadata ClickHouse keeps in memory.
- **merges and merge_ms** after the live phase: the background work the partitioning causes.
- **selected_parts per query**: how many parts a query had to open; **read_rows**: how much partition pruning and the primary index could skip.
- **drop_ms and mutated_written_bytes**: what removing a day costs.
- **DelayedInserts / RejectedInserts**: one partition went past the part limits.

## Pitfalls

- **Partitions do not speed up the queries that matter.** A query that filters on the leading sort key columns is fast with any reasonable partitioning; finer partitions only add parts to open.
- **The limits are per partition, the costs are per part.** Hour partitions rarely trip `parts_to_delay_insert`, because the parts are spread out, but the total part count, the merges and the memory for part metadata all grow.
- **Coarse partitions make deletion a rewrite.** With month partitions, removing one day (retention, a GDPR request for a day) is a mutation of a whole month.
- **Late data makes fine partitions worse, and coarse partitions only slightly worse.** The parts it creates in old partitions are small and merge slowly.
- **A bulk load hides the problem.** Loading 30 days in big blocks writes few parts per partition; the live trickle of small batches with late rows is what shows the difference.
