# Dashboard query report: Postgres vs ClickHouse at scale

*Stage 4, artifact 1 (PRD section 10). Source: experiment W1, run `w1-20261203-0045` (2026-12-03). Method, predictions and the full analysis: [notebook/stage-4/experiments/W1/Explanation.md](../../notebook/stage-4/experiments/W1/Explanation.md). How to run it again: [loadtests/k6/stage-4/W1/README.md](../../loadtests/k6/stage-4/W1/README.md). Raw results: [data/w1/](data/w1/).*

## Summary

The same four dashboard questions were run on the Stage 1-3 Postgres `events` table and on the Stage 4 ClickHouse `events_raw` table, holding the same rows, at 1M, 10M, 100M and 300M rows.

- **ClickHouse wins every wide query, and the gap grows with the data.**
  - The 30-day per-day chart (Q3) at 300M: **207 ms vs 16.4 s (79×)**.
  - Top types over a day (Q2): **13 ms vs 367 ms (28×)**.
  - Postgres reads the whole 45 GB table from disk for Q3, every time, warm or cold.
- **Postgres wins the point lookup at every size:** 0.9 ms vs 23 ms at 300M (26×). ClickHouse has no index that points at one row.
- **A narrow, index-covered range is a near tie:** the last hour per minute (Q1) is 11.5 ms (Postgres) vs 9.7 ms (ClickHouse) at 300M, with Postgres faster up to 100M.
- **ClickHouse needs 4.7× less disk:** 15.0 GB vs 71.3 GB at 300M (50 vs 238 B/row).

**Decision for step 9:** serving the dashboard from ClickHouse is justified, and the Postgres `events` table can be retired. The one query that gets slower is the lookup of a single event by id (`GET /v1/events/:id`). At 23 ms warm (35 ms p95) and 84 ms cold at 300M, it stays well inside the 200 ms API target.

## Setup

| | Postgres | ClickHouse |
| --- | --- | --- |
| Version | 15.17 | 25.8.33.6 |
| Container | 4 CPUs, 6 GB, no swap | 4 CPUs, 6 GB, no swap |
| Table | `events`: payload `jsonb`, PK (tenant_id, event_id), index (tenant_id, occurred_at), vacuumed after each load | `events_raw`: day partitions, sorting key (tenant_id, type, occurred_at, event_id), bloom filter on event_id |
| Settings | `shared_buffers` 1.5 GB, `work_mem` 64 MB, 4 parallel workers, `random_page_cost` 1.1 | the stack's own |

- **Data:** synthetic events from `clickhouse/generator/generate.sql` (1000 skewed tenants, 21 types, 30 days), the identical rows copied into Postgres. Both engines returned the same answer for every query at every size.
- **Queries**, all for the heaviest tenant (10 % of rows):

  | | Question | Rows matched at 300M |
  | --- | --- | --- |
  | Q1 | count per minute, last hour | 41.6k |
  | Q2 | top 10 types, last day | 1.0M |
  | Q3 | count + average value per day, 30 days | 30.5M |
  | Q4 | one event by (tenant, id) | 1 |

- **Runs:** 20 warm runs and 3 cold runs (engine restarted, OS page cache dropped) per query, engine and size.
- **Validity:** no swapping in any measure window, at least 8 GiB of memory free.
- **One machine:** the numbers are relative.

## Latency

Warm p50, client-side (Node on the host → Docker port → engine), in ms:

| Query | Engine | 1M | 10M | 100M | 300M | Postgres / ClickHouse at 300M |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 last hour | Postgres | 0.61 | 0.92 | 3.90 | 11.54 | 1.19 |
| | ClickHouse | 5.12 | 5.31 | 8.22 | 9.66 | |
| Q2 one day | Postgres | 1.57 | 12.22 | 100.2 | 367.2 | 28.1 |
| | ClickHouse | 4.72 | 5.48 | 9.29 | 13.09 | |
| Q3 30 days | Postgres | 72.3 | 826.1 | 4,924.5 | 16,428.1 | 79.2 |
| | ClickHouse | 8.75 | 16.15 | 93.07 | 207.5 | |
| Q4 by id | Postgres | 0.36 | 0.45 | 0.83 | 0.90 | 0.039 |
| | ClickHouse | 5.05 | 8.26 | 17.01 | 23.03 | |

![Warm p50 latency by size, one panel per query (log scales)](img/w1/p50_ms-mode_warm.png)

Cold p50 (ms):

| Query | Engine | 1M | 10M | 100M | 300M |
| --- | --- | --- | --- | --- | --- |
| Q1 | Postgres | 9.51 | 10.37 | 15.33 | 23.79 |
| | ClickHouse | 8.16 | 10.24 | 17.40 | 22.26 |
| Q2 | Postgres | 14.31 | 64.85 | 349.8 | 987.9 |
| | ClickHouse | 7.88 | 11.74 | 20.58 | 25.02 |
| Q3 | Postgres | 206.4 | 2,108.9 | 5,245.9 | 16,674.3 |
| | ClickHouse | 17.1 | 33.44 | 195.7 | 328.0 |
| Q4 | Postgres | 6.71 | 7.59 | 9.32 | 9.55 |
| | ClickHouse | 11.34 | 19.49 | 64.58 | 83.75 |

![Cold p50 latency by size](img/w1/p50_ms-mode_cold.png)

## `read_rows` evidence: why the gaps look the way they do

Rows each engine had to look at:
- **ClickHouse:** `read_rows` from `system.query_log`.
- **Postgres:** rows produced plus rows removed by the scan nodes of `EXPLAIN (ANALYZE, BUFFERS)`.

| Query, 300M | Rows matched | Postgres rows looked at | ClickHouse `read_rows` | Postgres data touched | ClickHouse data read (uncompressed) |
| --- | --- | --- | --- | --- | --- |
| Q1 | 41,596 | 41,596 | 352,256 | (index only) | 3.1 MB |
| Q2 | 998,585 | 998,585 | 1,015,808 | 1.54 GB of heap pages | 10.2 MB |
| Q3 | 30.47M | **300,000,000** | 30,474,240 | **45.37 GB** (the whole heap) | 548.5 MB |
| Q4 | 1 | 1 | 163,840 | 40 kB | 13.2 MB |

![Rows read by size](img/w1/read_rows-mode_warm.png)

**What the table shows:**

- **Q3: Postgres has to read every row of every tenant.** The tenant's rows sit on every heap page, so the planner reads the whole table with a parallel sequential scan: all columns, all 300M rows. It then parses the `jsonb` payload for the value and sorts 30M rows (spilling about 1.9 GB to disk) to group by day.
  - The heap is 7.6× larger than the container's memory, so even a warm run streams it from the NVMe again. 1,260 GB were read from the disk during the 300M measurements, at up to 3.3 GB/s (node_exporter).
  - ClickHouse prunes to the tenant by its sorting key and reads only three columns: about 83× fewer bytes, which matches the 79× latency gap.
- **Q2: Postgres pays one heap fetch per matching row** (`type` is not in the index), and its time grows linearly with the matched rows (0.30 to 0.47 µs per row from 1M to 300M). ClickHouse reads two compressed columns of the same rows.
- **Q1: both read little.** Postgres answers from the (tenant_id, occurred_at) index alone (an index-only scan, 0 heap fetches). ClickHouse reads whole 8192-row granules: 8.5× more rows than needed, but narrow ones. Fixed per-query costs decide, and ClickHouse has a floor of about 5 ms per query (HTTP request, at least one granule).
- **Q4: Postgres walks a B-tree to one row, and the depth grows only with log(rows):** 300× more rows gave only 2.5× more time.
  - ClickHouse can only skip granules: tenant by sorting key, then a bloom filter per 4 granules with about 1 % false positives.
  - The false positives grow with the tenant's size, so it reads 163,840 rows (20 granules) to return one at 300M. That is why its lookup cost grows with the data while Postgres' does not.

## Disk and compression

| Size | Postgres | B/row | ClickHouse | B/row | Ratio |
| --- | --- | --- | --- | --- | --- |
| 1M | 237 MB | 237 | 47.8 MB | 48 | 4.97× |
| 10M | 2.37 GB | 237 | 0.485 GB | 48 | 4.89× |
| 100M | 23.73 GB | 237 | 4.88 GB | 49 | 4.86× |
| 300M | 71.31 GB | 238 | 15.03 GB | 50 | 4.74× |

![Disk use by size](img/w1/bytes_on_disk-object_total.png)

- **Postgres at 300M:** heap 45.37 GB, primary key 14.33 GB, (tenant, occurred_at) index 11.59 GB. The indexes, which make Q1 and Q4 fast, are 36 % of the total. Postgres does not compress rows this small.
- **ClickHouse at 300M:** 14.65 GB compressed from 27.69 GB (1.89×). The ratio is low because the synthetic data is mostly random. Random `event_id` UUIDs do not compress at all (4.68 GB, 31 % of the table), while `tenant_id` and `type` together take 14.6 MB. Real events, with repeated payload shapes, should compress better.

## Memory

ClickHouse's peak memory per query (`query_log.memory_usage`) was 7.9 to 21 MB in every case. Postgres' in-memory hash and sort nodes were small (24 kB to 1.5 MB). Its Q3 sort went to temp files instead: about 380 MB per process at 300M.

For both engines, the memory that matters is what they can cache:
- ClickHouse's three Q3 columns (about 0.55 GB) fit in its 6 GB, so warm runs read nothing from disk.
- Postgres' 45 GB heap does not fit, so warm and cold Q3 differ by only 1.5 %.

![Peak memory per query (Postgres Q3: on-disk sort size)](img/w1/memory_bytes-mode_warm.png)

## Where ClickHouse loses, and what that means for EventPulse

| Case | Evidence | Consequence |
| --- | --- | --- |
| Point lookup by id | 23 ms vs 0.9 ms warm, 84 ms vs 9.6 ms cold at 300M; cost grows with tenant size | `GET /v1/events/:id` stays inside the 200 ms target. If lookups ever become hot, they need a key-value store or the id in the sorting key, not a bigger bloom filter |
| Tiny queries | ~5 ms floor per query; Postgres wins Q1 and Q2 at 1M | batch widget queries; avoid one query per row or per id |
| Narrow index-covered ranges | Q1 is a near tie up to 300M | no reason to move such queries, but no reason to keep Postgres for them either |
| Frequent updates | not measured in W1 (ClickHouse rows are replaced by merges, `ReplacingMergeTree`) | the event store is append-only; mutable state (tenants, API keys, checkpoints) stays in Postgres |

## Validity and limitations

- **Two earlier full runs were discarded** by criteria fixed before the run:
  - one for swapping;
  - one for swapping at 1M and a failed `VACUUM` at 100M+, which left Postgres' visibility map empty and made its Q1 too slow.

  The setup was fixed (no container swap, `vm.swappiness` 1, 2 GB `/dev/shm`, a vacuum check after every load) before the run reported here. The 1M trial also found and fixed a bug in the data generator (tenant, type and value were derived from one random number).
- **One machine:** both engines share one NVMe and memory bus. Numbers are relative.
- **Synthetic, random-heavy data and one tenant** (the heaviest, 10 % of rows).
- **Postgres' heap is four time-ordered runs**, one per load step.
- **Postgres ran with default `jit`**, and its Q3 plan used a sort that spilled to disk. Tuning (more `work_mem`, a hash aggregate, `jit=off`) might shorten Q3. It cannot avoid reading the 45 GB heap, which is most of the time.
- **Only 3 cold runs per cell.**
- **Load times are not compared:** the machine slept during the 300M Postgres index build, and the two engines' load steps are not comparable.
