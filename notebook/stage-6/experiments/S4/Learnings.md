# S4 Learnings: partitioning, pruning and retention

A partitioned table is one logical table made of many physical tables. The parent holds no rows; it only knows the
rule (here: `RANGE (ts)`, one partition per month) and its partitions. Each partition is an ordinary table with its
own files, its own indexes, its own statistics and its own vacuum. Queries and inserts go to the parent, and
Postgres sends them to the right partitions.

What happens to one query, step by step:

1. The planner sees `FROM ev_part WHERE ...` and looks at the partition bounds (the partition descriptor, cached
   per connection).
2. **Plan-time pruning:** if the WHERE clause compares the partition key with values known now (constants, or the
   values of a custom plan), it throws away every partition whose range cannot match. Only the rest are opened,
   locked and planned.
3. **Run-time pruning:** if the values are only known at execution (a generic plan with `$1`, a join, a subquery),
   all partitions stay in the plan and the executor removes the impossible ones when it starts
   (`Subplans Removed: N` in EXPLAIN).
4. Each remaining partition is scanned with its own plan (an index scan here, a seq scan there), and an `Append`
   (or a `Merge Append` for sorted output) glues the results together.
5. If the query does not constrain the key at all, every partition is planned and scanned.

Retention is where partitioning pays off most: old data is a whole partition, and a partition is a table you can
drop.

See also: `docs/adr/0022-partitioning-keys-and-dedup.md`, "Time partitioning" and "Partition maintenance and
retention" in `docs/postgres-notes.md`, `services/partition-maint`, `docs/runbooks/partition-maint.md`,
[S3 Learnings](../S3/Learnings.md) (WAL). Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Partition key and pruning.** Pruning works only on conditions the planner can compare with the bounds directly:
`ts >= X AND ts < Y`, `ts = X`, `ts IN (...)`. A condition on another column (`tenant_id = 5`, `id = 42`) says
nothing about which month a row is in, so every partition is a candidate. The key wrapped in a function
(`date_trunc('day', ts) = X`, `ts::date = X`) cannot be compared with the bounds either: no pruning, although for a
human the month is obvious.

**A unique key must contain the partition key.** Each partition has its own indexes; there is no index across
partitions. So `PRIMARY KEY (id)` is impossible: Postgres could only check uniqueness inside one partition. The key
becomes `(id, ts)`. The cost shows in lookups by `id` alone: one index probe per partition. (EventPulse's ADR 0022 is
about exactly this: the dedup keys had to get a deterministic time column.)

**Partition-wise pain: planning.** For every partition that survives plan-time pruning the planner opens the table,
takes a lock, reads its statistics and builds a sub-plan. That cost grows linearly with the number of partitions.
With 12 partitions it is invisible; with thousands, planning an unpruned query, or a generic plan (which keeps every
partition until execution), can take longer than running it.

**Generic vs custom plans.** A prepared statement is planned with the actual values for its first 5 executions
(custom plans), then Postgres may switch to one generic plan with placeholders if that is not estimated to be worse
(`plan_cache_mode = auto`). A generic plan cannot prune at plan time, so it contains all partitions and prunes at run
time. Run-time pruning skips the scans but not the work of opening and locking every partition at executor start.
node-postgres sends unnamed statements unless a `name` is given: planned every call, always custom.

**Locks per partition.** Every relation a query opens (each partition and each index it plans) gets an
`AccessShareLock`, held until the transaction ends. The first 16 per backend use fast-path slots; the rest go to the
shared lock table, sized `max_locks_per_transaction x (max_connections + max_prepared_transactions)`. An unpruned
query over thousands of partitions takes thousands of locks; enough such sessions at once can hit "out of shared
memory".

**Relation cache per connection.** Each backend caches what it learned about every table it touched (columns,
indexes, partition bounds) in `CacheMemoryContext`. A new connection starts empty, so its first query against a
partitioned table pays for loading the parent and the partitions it touches, and every connection that has scanned
5000 partitions keeps their entries in its private memory. Multiply by the pool size.

**`Merge Append` and the DEFAULT partition.** For `ORDER BY ts DESC LIMIT 20` across range partitions, Postgres can
use an ordered `Append` that reads the newest partition first and stops early, because range partitions do not
overlap. A DEFAULT partition can hold rows of any range, which breaks that ordering; then it falls back to
`Merge Append` over every partition's index scan, starting all of them.

**DELETE leaves dead rows.** `DELETE` does not remove rows; it marks each row version dead (sets `xmax`) and writes a
WAL record per row (plus a full-page image of every page touched for the first time after a checkpoint). The rows
are still in the file until VACUUM, which has to read the heap pages with dead rows and **every index of the table
in full** to remove the index entries that point to them, writing WAL again. Afterwards the space is free for new
rows of the same table but the file does not shrink (only trailing empty pages are cut off). `VACUUM FULL` or
`pg_repack` rewrites the table to give the space back, at the cost of a full rewrite (and, for VACUUM FULL, an
exclusive lock).

**Autovacuum thresholds.** Autovacuum vacuums a table when its dead rows exceed `autovacuum_vacuum_threshold` (50) +
`autovacuum_vacuum_scale_factor` (0.2) x its live rows. On a 20M-row table that is about 4M dead rows: deleting one
month (1.7M) does not trigger it, and the dead rows sit there. Each partition has its own threshold (about 330k for
a 1.7M-row partition).

**DROP is metadata.** `DETACH PARTITION` removes the partition from the parent in the catalog; `DROP TABLE` removes
the catalog entries and unlinks the files. No row is read, almost no WAL is written, the disk space comes back at
once, and nothing is left to vacuum. Plain `DETACH` takes an `ACCESS EXCLUSIVE` lock on the parent for a moment, so
queries on the table wait for it (and it waits for queries already running). `DETACH ... CONCURRENTLY` avoids that
but is refused when the table has a DEFAULT partition (why `services/partition-maint` detaches in a short
transaction with `lock_timeout`).

**Too many tiny partitions.** Each partition is several files (heap, free space map, visibility map, one per index,
TOAST), a catalog entry per relation, a relcache entry per backend that touched it, and a planner sub-plan. Rules of
thumb: keep partitions in the low hundreds per table, size them so most queries touch one or a few, and pick the
granularity by the retention unit (drop a day? partition by day).

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| EXPLAIN: partitions in the plan | 1 (or the few the range covers) | all of them = the query does not constrain the key, or wraps it in a function |
| EXPLAIN: `Subplans Removed: N` | | run-time pruning: the plan still contains every partition (generic plan) |
| EXPLAIN: `Planning Time` vs `Execution Time` | planning << execution | planning >= execution: too many partitions planned |
| `Merge Append` over every partition for `ORDER BY ... LIMIT` | `Append` with early stop | a DEFAULT partition (or overlapping order) prevents ordered Append |
| `n_dead_tup` after a retention DELETE | | about the deleted rows, until VACUUM; autovacuum may not come |
| table size after DELETE + VACUUM | | unchanged: the space is reusable, not returned |
| WAL during retention | a few KB (DROP) | hundreds of MB (DELETE, then VACUUM again) |
| `pg_locks` per session | tens | thousands = unpruned queries over many partitions |
| `CacheMemoryContext` per backend | a few MB | tens or hundreds of MB with thousands of partitions touched |
| wait event `Lock` / `relation` during retention | | queries queued behind DETACH's ACCESS EXCLUSIVE lock |

## Pitfalls

- **Partitioning a table that is queried without the key.** Every partition becomes one more index probe; lookups
  by id get slower, not faster.
- **Hiding the key in a function or a cast.** `WHERE ts::date = '2026-03-04'` scans every partition; write it as a
  range `ts >= '2026-03-04' AND ts < '2026-03-05'`.
- **Too many partitions.** Daily partitions kept for years, or hourly ones: planning time and per-connection memory
  grow with the count even for queries that touch one partition through a generic plan.
- **Expecting DELETE + VACUUM to free disk.** It frees space inside the table. To shrink: drop partitions, or rewrite.
- **Waiting for autovacuum after a big DELETE.** Below 20% of the table it may never come; the dead rows slow down
  scans and index lookups until it does.
- **A long query during DETACH.** DETACH waits for it, and every new query on the table queues behind DETACH. Use
  `lock_timeout` and retry.
- **Forgetting the DEFAULT partition.** It catches rows for missing partitions (writes never fail), but it costs
  ordered-Append plans, blocks `DETACH CONCURRENTLY`, and creating a partition for a range that has rows in DEFAULT
  fails until they are moved out.
- **Comparing a cold table with a warm one.** The first scan of a 1.5 GB table reads from disk; the same query a
  second later reads from memory. Warm both alike, or say which.
