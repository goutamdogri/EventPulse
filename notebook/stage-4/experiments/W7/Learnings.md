# W7 Learnings: the ordering key is an access-pattern decision

A ClickHouse table has **one physical order**, set by its `ORDER BY` (the sorting key, which by default is also the primary key). Rows are stored in that order, and the primary index remembers the key of every 8,192nd row. A query is fast when its filter pins the **leading** columns of that key, because then the index can point at a few contiguous ranges and skip everything else. A filter on a column that comes later in the key, or not at all, gets little or no help: the query reads much more than it returns. There is no single key that is best for every query, so the key has to be chosen from the queries the system really runs. W7 measures what happens to queries that do not match `events_raw`'s key `(tenant_id, type, occurred_at, event_id)`, and what three fixes cost.

What happens, step by step:

1. The partition key (`toYYYYMMDD(occurred_at)`) first drops whole days that the time filter excludes.
2. Inside each remaining part, the primary index is searched with the WHERE clause. With `tenant_id = X` it finds the one range of tenant X; with `tenant_id = X AND type = Y` the smaller range of that pair.
3. With no condition on `tenant_id`, every tenant's range may contain matching rows, so the index cannot exclude much: the query reads the whole day.
4. A **skipping index** (for example minmax on `occurred_at`) stores a small summary per block of granules; a granule whose summary cannot match is skipped. It only helps if the data happens to be clustered on that column.
5. A **projection** stores the rows a second time in another order, inside the same table. The planner picks the projection when it would read fewer granules.
6. A **different sort key** helps the new access pattern and hurts the old one.

See also: [W1 Learnings](../W1/Learnings.md) for parts, granules and the primary index, [W5 Learnings](../W5/Learnings.md) for what cardinality does to the key, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Sorting key and primary key

`ORDER BY (tenant_id, type, occurred_at, event_id)` sorts the rows of each part by tenant, then type inside a tenant, then time inside a type. The primary index is sparse: one entry (the key values) per granule of 8,192 rows, kept in memory. It is not a B-tree pointing at single rows. It narrows a query to ranges of granules, and those granules are read whole.

### Leading columns and why order matters

The index can binary-search a condition on the first key column directly. A condition on the second column only helps within each value of the first: if `tenant_id` is fixed, `type` narrows further; if it is not, ClickHouse uses a slower "generic exclusion search" that can skip a granule only if its key range proves no row matches. With 1,000 tenants interleaved, most granules contain the type somewhere, so almost nothing is skipped. That is why `(tenant, type, time)` is great for "tenant X, type Y" and useless for "all tenants, last hour".

### Partition pruning is not the primary index

The day partition already cuts a time-range query down to the days it touches. So "all tenants, last hour" does not scan the whole table: it scans the whole **day**. That is still 24 times more than the hour needs, and a "last 5 minutes" query would read 288 times more.

### Granule

The unit ClickHouse reads: 8,192 rows (by default) of every column the query needs. A query that matches 100 rows spread over 100 granules reads 819,200 rows. `read_rows` in `system.query_log` counts granules read x their rows, not matching rows.

### Skipping index (data skipping index)

An extra, small structure per block of granules (`GRANULARITY 1` = per granule): minmax stores the min and max of an expression, set and bloom filters store the values seen. A query can skip blocks whose summary cannot match. A minmax index on `occurred_at` helps only if a granule's rows have a narrow time range. With the key `(tenant, type, time)`, that is true for very large (tenant, type) groups (a granule covers a few hours of one group) and false for the many small groups packed into a granule (their rows cover the whole day). So the index skips little, but costs almost nothing.

### Projection

A hidden part inside each part of the table, with the same rows (or an aggregate of them) in another order. Inserts and merges maintain it automatically, so it costs write time and disk (a full copy for `SELECT *`). At query time the planner compares how many granules the main table and each projection would read, and picks the smaller. `system.query_log.projections` shows when one was used.

### Choosing a key from the queries

A key should start with the column every important query pins (here the tenant, enforced by the API and the row policy). Then the next most selective filter, then time. A time bucket first (`toStartOfHour(occurred_at)`) makes "everything in this hour" cheap, but "one tenant and type over a month" now needs a range per hour instead of one per day.

### EXPLAIN indexes = 1

Shows, for each index step (MinMax / Partition, PrimaryKey, Skip), how many parts and granules were kept out of how many. It explains `read_rows` before running the query: "Granules: 203/203" under PrimaryKey means the key did nothing for that query.

## Signals and what they mean

- **read_rows vs result**: much bigger than the rows that match = the index did not narrow the scan.
- **selected_marks**: granules chosen. Compare between variants for the same query.
- **projections in query_log**: empty = the main table was read; `raw_proj.by_time` = the projection was chosen.
- **p50 / p95 server time**: follows rows read for warm queries.
- **bytes_on_disk and projection_bytes**: what each fix costs in storage; **insert_ms and merge_ms**: what it costs at write time.
- **result_hash**: the same answer from every variant; a difference would mean the variants hold different data.

## Pitfalls

- **Warm queries hide I/O.** The page cache holds most of a 1.5 GB table on this machine, so latency reflects CPU work on rows read, not disk. Cold runs would show bigger differences.
- **Small absolute times.** At 50M rows even a full-day scan takes tens of milliseconds. The ratios (rows read, marks) are the result; the milliseconds grow with the table.
- **One part per day is not guaranteed.** After the merges a day may still have a few parts; each part has its own index, and `selected_parts` shows how many were opened.
- **The projection doubles writes.** A projection that fixes one query is paid by every insert and merge, forever.
- **Skewed data changes the picture.** `bench_0` holds 10 % of the rows and `type_0` 22 %: a query for a small tenant or type would read far fewer rows, with every variant.
- **Row policies and FINAL are not in play here.** The real `events_raw` is a ReplacingMergeTree read with a row policy for the query API; W7 isolates the key on a plain MergeTree.
