# W1 Learnings: row store vs column store

Postgres and ClickHouse both answer SQL, but they keep the bytes on disk in opposite ways, and that decides which questions are cheap for each.

Postgres is a **row store**. Each row is kept together in 8 kB pages (the heap), and B-tree indexes point at single rows.

ClickHouse is a **column store**. Each column is a separate compressed file, the rows are sorted by a key, and the only index is a sparse one: one entry per 8192 rows.

A dashboard question usually touches a few columns of very many rows. A lookup touches all columns of one row. The two layouts make opposite trade-offs between those two cases. The way a query pays for its answer:

1. The engine decides which part of the table can hold the answer. Postgres uses an index or reads the whole heap. ClickHouse uses partitions, the sparse primary index and skip indexes.
2. It reads that part from its own cache, the OS page cache, or the disk. A row store reads whole rows. A column store reads only the columns named in the query, compressed.
3. It decodes and filters the rows. Postgres parses `jsonb` to get the value; ClickHouse has a plain `Float64` column.
4. It aggregates, usually on a small hash table.
5. It sends the result.

Steps 2 and 3 grow with the number of rows the engine has to look at, not with the size of the answer.

See also: [notebook/stage-3/learning](../../../stage-3/learning) for the Stage 3 notes, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

**Heap and pages (Postgres).** The table's rows live in 8 kB pages, in roughly the order they were inserted. One row of the W1 `events` table takes roughly 140 B: a 24 B header, the uuid, tenant, type, three timestamps, and the `jsonb` payload. So a page holds about 58 rows. Reading one row means reading its whole page. Reading one column of every row means reading every page.

**B-tree index.** This is a sorted tree of (key → row address). Finding one key costs one root-to-leaf walk, about 3 to 4 pages even for hundreds of millions of keys, because each page has hundreds of entries. Then one heap page.

`events_tenant_time_idx` (tenant_id, occurred_at) turns "this tenant, this hour" into one contiguous range of the index. But every matching row still needs its heap page, unless the visibility map lets the engine skip it (see index-only scan).

**Index-only scan and the visibility map.** If the index already holds every column the query needs (Q1 needs only `tenant_id` and `occurred_at`), Postgres can skip the heap. It can do that only for pages marked "all visible" in the visibility map, which `VACUUM` maintains. Without a vacuum after a load, the same plan visits the heap anyway.

**Bitmap heap scan.** For a medium number of rows, Postgres first collects the matching row addresses from the index into a bitmap, sorted by page. Then it reads each page once, in page order. This is cheaper than jumping around for every row, and cheaper than reading the whole table.

**Sequential scan, and parallel seq scan.** This reads every page of the heap. The planner picks it when the matching rows are spread over most pages anyway. In W1's data, one tenant is about 10 % of the rows, and those rows sit on almost every page. With `max_parallel_workers_per_gather = 4`, up to 4 workers each read part of the table.

**Columnar layout and compression (ClickHouse).** Each column is stored apart, in blocks compressed with LZ4 (or ZSTD for `payload`). A query that names three columns reads three files. Similar values next to each other compress well: sorted tenant ids, nearby timestamps, low-cardinality types. Random values compress badly, for example random UUIDs at 16 B each.

The compression ratio is uncompressed bytes / compressed bytes, and it is different for every column.

**Sorting key, granules and the sparse primary index.** `events_raw` is sorted by (tenant_id, type, occurred_at, event_id) inside each part. Every 8192 rows form a granule, and the primary index keeps only the first key of each granule, so it is small enough to stay in memory.

A filter on a prefix of the key (`tenant_id = …`) skips the granules that cannot match. A filter on a later column (`occurred_at`) only helps within one value of the columns before it (one tenant + one type). ClickHouse always reads whole granules, so it can read up to 8191 rows more than it needs per range.

**Partitions.** `PARTITION BY toYYYYMMDD(occurred_at)` keeps every day in separate parts. A time filter skips whole days before the index is even looked at.

**Skip index (bloom filter).** `idx_event_id` keeps, for every 4 granules (32768 rows), a bloom filter of the `event_id`s. A bloom filter can say "certainly not here" or "maybe here", with about 1 % false positives at this setting.

A point lookup by `event_id` has to check the bloom filter of every block of the tenant. That cost grows with the tenant's size, unlike a B-tree walk.

**FINAL and ReplacingMergeTree.** `events_raw` may hold the same event twice until a background merge replaces the older copy. `FINAL` merges at read time, so a lookup returns one row. The query API's lookup uses it, so W1 uses it for Q4. Q1 to Q3 do not: the generator never produces duplicates, and the dashboard's aggregates in production come from the Path A / Path B tables, not from raw scans.

**Caches between the disk and the query.**

- Postgres has `shared_buffers` (its own page cache, 1.5 GB here).
- ClickHouse has the mark cache (where each granule starts in each column file), and here a lazily loaded primary index.
- Both sit on top of the **OS page cache**: file pages the kernel keeps in free memory.
- In a container, page cache counts toward the container's memory limit (6 GB here). So a table bigger than about 6 GB cannot be fully cached, however often it is read.

"Warm" means the touched pages are in one of these caches. "Cold" means none are, and every byte comes from the NVMe.

**Write amplification of indexes.** Every B-tree index is a second copy of its key columns plus a row address. Two indexes on `events` can be a third or more of the table's total size. ClickHouse's sparse index is a few MB per hundred million rows.

## Signals and what they mean

- **Client time** (ms) is the time from sending the query to having the whole answer in Node. It includes the network hop through Docker and HTTP / protocol overhead, which is about the same for every query of one engine. For tiny queries that overhead *is* the latency. Instantaneous, one value per run.
- **Server time** comes from ClickHouse's `query_duration_ms` and Postgres' `Execution Time` (from `EXPLAIN ANALYZE`, run separately). It is the engine's own work, without the hop. Client minus server is the fixed cost of talking to that engine.
- **Rows read:**
  - ClickHouse's `read_rows` counts rows in the granules it decided to read, so it is rounded up to whole granules.
  - For Postgres I sum, over the scan nodes of the plan, the rows they produced plus the rows they removed with a filter.

  Both mean "rows the engine had to look at". This is the number the hypothesis is about: latency should follow it.
- **Bytes read:**
  - ClickHouse `read_bytes` is the uncompressed bytes of the columns read.
  - Postgres is (shared hit + shared read blocks) × 8 kB: page accesses, from either cache. An access is counted every time, so a page visited twice counts twice: it is "pages touched" only for a scan that visits each page once.

  They are not the same unit, because one is decompressed column bytes and the other is whole pages. Comparing the ratio between sizes is safer than comparing the two engines directly.
- **Bytes from the OS:**
  - ClickHouse `ProfileEvents['OSReadBytes']`;
  - Postgres "shared read" blocks × 8 kB.

  These are bytes that were not in the engine's own cache. They came from the page cache or the disk. In a cold run they are disk reads.
- **Memory:**
  - ClickHouse `memory_usage` is the query's peak tracked memory.
  - Postgres reports only its hash and sort nodes (`Peak Memory Usage`, `Sort Space Used`). Its real working set is `shared_buffers` plus the page cache, which no query owns.
- **Disk size:**
  - Postgres: `pg_relation_size` per relation (heap, TOAST, each index).
  - ClickHouse: `bytes_on_disk` per table and compressed / uncompressed bytes per column.
  - Bytes per row = size / rows. The compression ratio applies to ClickHouse only, since Postgres compresses only values over about 2 kB (TOAST), which W1's payloads never reach.
- **Host signals (Grafana):**
  - disk read bytes and reads per second;
  - page cache size;
  - iowait;
  - IO pressure (PSI: the share of time some task waited for IO);
  - swap.

  These are cumulative counters shown as rates, except page cache size and available memory, which are instantaneous.

## Pitfalls

- **Same data, or the comparison means nothing.** Both engines must hold exactly the same rows. The loader copies ClickHouse's rows into Postgres, and both the row counts and every query's answer are checked.
- **Generator randomness.** ClickHouse merges identical expressions, so two calls to `randCanonical()` in one SELECT return the same number. Each column's random draw needs its own argument (`randCanonical(1)`, `randCanonical(2)`, …). Otherwise columns that should be independent are secretly derived from each other: in this case every tenant had a single type.
- **The insert order shapes Postgres.** The heap is in insert order, and "rows of one hour" are only close together if they were inserted together. The loader copies each size's rows in `occurred_at` order, so the heap is 4 time-ordered runs, one per size step. Real ingestion is closer to one long time-ordered run.
- **Resource fairness.** The engines get the same CPU and memory limits. Postgres' settings are tuned to that budget: the defaults (128 MB `shared_buffers`) would measure a misconfigured Postgres.
- **Caches between repeated runs.** A warm run measures memory speed, a cold run disk speed. Neither is "the" number. A dashboard is mostly warm for recent data and cold for old ranges.
- **The table outgrowing memory changes the regime.** Below about 6 GB a table can stay in cache. Above it, every full scan reads the disk again, even "warm". Expect a jump between sizes, not a smooth line.
- **Granule rounding.** ClickHouse's `read_rows` can be much larger than the rows matched (whole granules), so reading more rows does not mean slower.
- **Tiny queries measure the protocol.** At sub-millisecond work, client time is mostly the Docker hop and the HTTP request (ClickHouse) or the wire protocol (Postgres). It is not the engine.
- **Measuring disturbs.** `EXPLAIN ANALYZE` adds timing overhead to every plan node, so its time is never used as latency. The plans come from a separate run. `docker restart` and `drop_caches` in cold runs disturb anything else on the host, which is why the pipeline is stopped.
- **One machine.** Both engines share one NVMe and one memory bus. Numbers are relative, not what a dedicated server would do.
