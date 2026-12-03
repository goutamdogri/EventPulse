# W1 Experiment explanations

Status: COMPLETE. Results added 2026-12-03.

## Purpose

I want to know how the same dashboard questions behave in Postgres (the row store EventPulse used in Stages 1 to 3) and in ClickHouse (the column store of Stage 4) as the events table grows from 1M to 300M rows. This matters now because Stage 4 is about to retire the Postgres events sink and serve every dashboard from ClickHouse, and that decision should rest on numbers from this machine. Once I know the answer I can explain why a column store is the right tool for the dashboard, and name the cases where it is not (point lookups, frequent updates). The result goes into the dashboard query report that step 9 needs.

## Hypothesis

ClickHouse is slower than Postgres, or about the same, on single-row lookups, and far faster on scans and aggregations as the table grows. Postgres' time grows roughly linearly with the rows it has to look at.

The mechanism I think is behind it:

- **Postgres' B-tree** finds one row in about 4 page reads whatever the table size. Every other row it looks at costs a whole heap page with all its columns. A query that needs one column of 10 % of the rows reads the whole table, and must parse `jsonb` to get the value.
- **ClickHouse** reads only the named columns, compressed, and skips whole days and whole tenants with its partitions and sorting key. Its smallest read unit is a granule of 8192 rows. A lookup also has to test a bloom filter per 32768 rows of the tenant, so it pays a fixed cost (HTTP, granules) plus a cost that grows with the tenant.
- **Once the Postgres table no longer fits in its 6 GB** (cache included), a full scan has to come from the disk every time.

## Predictions (written before the run)

The data (`clickhouse/generator/generate.sql`), N rows in total:

- **Tenant `bench_0`.** Its share is P(rand³ × 1000 < 1) = P(rand < 0.1) = **10 % of all rows**.
- **Spread in time.** Uniform over 30 days = 720 hours.
- **Rows matched per query:**

| Query | Rows matched | 1M | 10M | 100M | 300M |
| --- | --- | --- | --- | --- | --- |
| Q1 last hour | 0.1 N / 720 | 139 | 1.4k | 13.9k | 41.7k |
| Q2 last day | 0.1 N / 30 | 3.3k | 33k | 333k | 1.0M |
| Q3 30 days | 0.1 N | 100k | 1M | 10M | 30M |
| Q4 | 1 | 1 | 1 | 1 | 1 |

**Disk.**

- **Postgres:** a row is about 24 (header) + 16 (uuid) + 8 + 8 (tenant, type) + 3 × 8 (timestamps) + 4 (+4 padding) + ~48 (`jsonb`) ≈ 136 B, + 4 B item pointer ≈ 140 B, so about 58 rows per 8 kB page.
  - heap: 300M × 140 B ≈ 42 GB;
  - primary key index (tenant, uuid): about 36 B per entry / 0.9 fill ≈ 12 GB;
  - (tenant, occurred_at) index: about 28 B per entry / 0.9 ≈ 9 GB;
  - **total ≈ 210 B/row: about 63 GB at 300M, 21 GB at 100M.**
- **ClickHouse:** random UUIDs do not compress (16 B). The other columns: payload with ZSTD about 11 B, value about 7 B, received_at about 6 B, offsets about 5 B, occurred_at sorted about 4 B, tenant / type / version close to 0.
  - That is **about 50 B/row: about 15 GB at 300M**.
  - The compression ratio should be only **2 to 3×**, because the synthetic data is mostly random.

1. **Disk size.** ClickHouse uses 3 to 5× less disk than Postgres at every size (≈ 50 vs ≈ 210 B/row). A third of Postgres' size is its two indexes.

2. **Q4 point lookup: Postgres wins at every size.**
   - **Postgres:** a B-tree walk of about 4 pages + 1 heap page. About 0.3 to 1 ms warm, flat from 1M to 300M (one more tree level at most).
   - **ClickHouse:** at least one HTTP round trip and one granule. About 5 ms at 1M. The bloom filter checks of `bench_0`'s blocks grow with the tenant: 0.1 × 300M / 32768 ≈ 900 blocks at 300M. So it rises to about 20 to 50 ms at 300M.
   - **Ratio:** 10× at 1M, 30 to 100× at 300M.
   - **Cold:** Postgres reads about 5 random pages (a few ms). ClickHouse must load marks and bloom index blocks (100 ms or more at 300M).

3. **Q1 last hour: close.**
   - **Postgres** can do an index-only scan of (tenant, occurred_at) after the vacuum: it looks at exactly the matched rows. About 0.5 ms at 1M, growing about linearly to 10 to 25 ms at 300M (41.7k index entries).
   - **ClickHouse** reads at least one granule per type of the tenant in the last day's partition: 21 types × 1 to 2 granules × 8192 ≈ 170k to 340k rows at 300M. That is more rows than Postgres, but only two narrow columns. About 4 to 10 ms at every size.
   - So Postgres is faster at 1M and 10M (ClickHouse's fixed overhead dominates). The crossover is around 100M, and ClickHouse is 2 to 3× faster at 300M.

4. **Q2 last day: ClickHouse wins from 10M on.**
   - **Postgres:** `type` is not in the index, so a bitmap heap scan visits every page of the day that holds a `bench_0` row. With about 58 rows per page and 10 % of them `bench_0`, that is almost every page of the day: 300M / 30 / 58 ≈ 172k pages ≈ 1.4 GB at 300M. That still fits in cache, so warm costs about 0.5 to 1 s at 300M, linear in the size: about 2 ms, 20 ms, 200 ms, 600 ms.
   - **ClickHouse** reads 2 columns of about 1M rows at 300M: about 5 to 15 ms.
   - **Ratio at 300M:** 50 to 100×.

5. **Q3 30 days: the biggest gap, with a jump.**
   - **Postgres** has to read every page: 10 % of the rows are on almost every page. Above about 6 GB of heap (between 10M and 100M rows) the heap cannot stay cached, so even warm runs read the disk. At about 1.5 GB/s that is 14 GB / 1.5 ≈ 9 s at 100M and 42 GB / 1.5 ≈ 28 s at 300M.
   - At 1M and 10M (0.14 and 1.4 GB, cached) it is CPU-bound: parsing 0.1N `jsonb` values and checking N rows. About 40 to 80 ms and 0.3 to 0.6 s.
   - **ClickHouse** reads 3 columns (occurred_at, value, has_value ≈ 17 B uncompressed) of 0.1N rows: 30M rows ≈ 510 MB uncompressed at 300M, at several hundred million rows per second on 4 threads. About 60 to 150 ms at 300M, under 20 ms at 1M.
   - **Ratio:** around 5× at 1M, more than 100× at 100M and 300M.

6. **Postgres degrades linearly with rows looked at, not with rows matched.**
   - On Q1, Q2 and Q3 its time per row looked at should stay within about 3× across sizes, until the table stops fitting in memory (Q3 at 100M+). From there it is disk-bound: time ∝ table bytes.
   - ClickHouse's time should grow much more slowly than the matched rows, because its fixed cost per query dominates up to about 10M.

7. **Memory is not the difference for these queries.**
   - ClickHouse's peak query memory stays below about 100 MB: small group-bys, read buffers of 4 threads.
   - Postgres' reported hash / sort memory stays below 1 MB.
   - The real memory difference is how much of each table the 6 GB can cache: all of ClickHouse's columns that the queries read (a few GB at 300M), but only a fraction of Postgres' heap.

8. **Cold vs warm.**
   - ClickHouse cold adds the compressed column bytes plus marks from disk: tens of ms up to a few hundred ms at 300M.
   - Postgres cold matters most for Q2 (about 1.4 GB of pages at 300M: 1 to 3 s). It matters little for Q3 at 100M+, which is already disk-bound when warm.

What I expect NOT to change: the answers (both engines must return the same numbers at every size), and Postgres' Q4 latency.

## Setup (planned)

| Item | Value |
| --- | --- |
| Engines | ClickHouse 25.8 (`ep-clickhouse`) and Postgres 15 (`ep-pg-bench`, only for W1). Both `cpus: 4` (not pinned) and 6 GB memory including page cache, on one host (12 CPUs, 14 GB, NVMe) |
| Postgres settings | `shared_buffers` 1.5 GB, `effective_cache_size` 4 GB, `work_mem` 64 MB, 4 parallel workers per query, `random_page_cost` 1.1, `jit` on (default), autovacuum off (`VACUUM ANALYZE` after each load) |
| Tables | ClickHouse `eventpulse_w1.events_raw` (the production definition: day partitions, sorting key (tenant_id, type, occurred_at, event_id), bloom filter on event_id, ZSTD payload). Postgres `events` as Stages 1 to 3 left it (payload `jsonb`, PK (tenant_id, event_id), index (tenant_id, occurred_at)) |
| Data | `clickhouse/generator/generate.sql`: 1000 skewed tenants, 21 skewed types, 30 days uniform, 85 % with a value. The same rows copied to Postgres, by day, in `occurred_at` order |
| Sizes | 1M, 10M, 100M, 300M total (grown in place) |
| Queries | Q1 count / minute, last hour; Q2 top 10 types, last day; Q3 count + average value / day, 30 days; Q4 one event by (tenant, event_id). All for tenant `bench_0` (`loadtests/k6/stage-4/W1/sql/`) |
| Runs per size × query × engine | 3 warm-up, 20 timed warm (engines alternating, the starting engine alternating too), 3 timed cold (engine restart + OS page cache dropped before each), 1 plan |
| Client | `tools/w1-bench` (Node 24 on the host, through the Docker ports) |
| Dashboard | [W1 - Postgres vs ClickHouse.json](../../../../infra/observability/dashboards/stage-4/W1%20-%20Postgres%20vs%20ClickHouse.json) |
| Versions | filled in after the run from `env.txt` |

## Method (planned)

1. Stop the pipeline (services, Kafka, Toxiproxy) so the two databases have the memory. Keep ClickHouse and the monitoring.
2. `make w1-run`. For each size it does three things:
   - loads the new rows into both engines;
   - records the disk sizes and checks that the row counts are equal;
   - runs the four query pairs warm and cold, saving the plans.
3. The headline numbers are the p50 of the warm runs and the median of the cold runs from `summary.tsv`, with rows and bytes read from `query_log` / `EXPLAIN`. Grafana is used to check validity and to see disk activity.
4. `make w1-chart` draws latency, rows read, bytes read and memory against size, one line per engine.
5. **Criteria for discarding, decided now:**
   - **Discard a size's numbers if:**
     - swap in or out during its measure window;
     - available memory below 2 GB during it;
     - the engines disagree on any answer (`same_answer = NO`).
   - **Discard a cold run if** the page cache did not drop before it (Grafana panel 2.3).
   - **A query cell with fewer than 5 timed runs** (MAX_SECONDS cut it short) is reported, but marked as such.
   - **A size SKIPPED** for disk is reported as not measured.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->

## What actually happened to the plan

The numbers below come from one run, `w1-20261203-0045` (results folder `loadtests/k6/stage-4/W1/results/w1-20261203-0045/`, copied to `docs/reports/data/w1/`). Before it, two full runs were discarded by the criteria decided before the run, and the plumbing trial found a bug in the data:

1. **Generator bug (trial, before any measured run).** The 1M trial returned one type per tenant for Q2. ClickHouse merges identical expressions, so the three `randCanonical()` calls in `clickhouse/generator/generate.sql` were one random number per row: tenant, type and value were all derived from it. Every tenant had a single type, and `bench_0`'s values were all below 100. This would have made Q2 meaningless and given ClickHouse a perfect sorting key for Q1. Fixed with `randCanonical(1)`, `(2)`, `(3)`. Checked afterwards: 21 types per tenant, values up to 1000.
2. **Run 1 (`w1-20261202-1450`), discarded: swapping.** The host swapped during the 100M and 300M measure windows: 14,753 pages swapped in at 100M and 9,815 at 300M (`increase(node_vmstat_pswpin{job="node"}[<window>])`, windows from its `runs.tsv`). Both containers were allowed as much swap as memory (Docker's default), so the kernel could swap database memory when a container reached its 6 GB.
   - Fix 1: `memswap_limit = mem_limit` on both containers (no swap at all).
   - Fix 2: `run.sh` empties the swap before each size's measurements and records the swap counters of every measure window in `runs.tsv`.
   - The folder of this run was not kept.
3. **Run 2 (`w1-20261202-1657`), discarded for two reasons.**
   - The 1M measure window swapped (9 pages in, 1207 out; `runs.tsv`): idle desktop memory, written out by the kernel at the default `vm.swappiness=60`.
   - More important: Postgres' `VACUUM` failed at 100M and 300M ("could not resize shared memory segment ... No space left on device": a parallel vacuum asks for 1 GB in `/dev/shm`, which was 1 GB). `run.sh` did not stop, because `set -e` is off inside a function called with `||`. Without the vacuum the visibility map was empty, and Q1's index-only scan did 12,565 heap fetches at 100M and 40,089 at 300M (`plans/<size>-q1-pg-warm.json`, "Heap Fetches"), so its Postgres Q1 numbers were too slow.
   - Fixes: `shm_size` 2 GB, every load step fails the size on error, a check after each load (2 indexes, this VACUUM recorded, at least 99 % of heap pages all-visible), and `vm.swappiness=1` during the run (restored on exit).
4. **Run 3 (`w1-20261203-0045`), used.**
   - Every load and measure step is `OK`, with 0 pages swapped in or out in every measure window (`runs.tsv`).
   - The machine went to sleep from 01:14 to 07:34, during the 300M Postgres index build: Prometheus has no `up{job="node"}` samples in that interval (`query_range`, step 600 s). So the 300M `pg_index` time in `load.tsv` (22,530 s) is not a real build time and is not used. The measurements were not affected: the 300M measure window (07:35:16 to 07:44:37) has 561 samples in 561 s (`count_over_time(up{job="node"}[561s])`).
5. **Smaller deviations:**
   - Postgres' Q3 warm runs at 300M stopped at 19 runs (the `MAX_SECONDS=300` cap; the minimum is 5).
   - At 1M and 10M the planner used a bitmap heap scan for Q3, not the sequential scan I expected; from 100M on it used a parallel sequential scan.
   - `env.txt` prints Postgres' memory settings with the unit glued on (`shared_buffers=1966088kB` is 196608 × 8 kB = 1.5 GB). The settings were as planned; only the printout was wrong (fixed in `run.sh` for later runs).

## Environment (from env.txt)

| Item | Value |
| --- | --- |
| Commit | `3a2b0307` + the run-3 fixes (committed afterwards as `8af6928f`) |
| Host | kernel 7.0.0-44-generic, 12 CPUs, 14.8 GiB memory, 16 GiB swap (0 used at the start), `vm.swappiness` 1 during the run |
| ClickHouse | 25.8.33.6, `cpus` 4 (not pinned), memory 6 GiB, memory+swap 6 GiB, `max_threads` auto(4), query cache off |
| Postgres | 15.17, `cpus` 4 (not pinned), memory 6 GiB, memory+swap 6 GiB, `shared_buffers` 1.5 GB, `effective_cache_size` 4 GB, `work_mem` 64 MB, 4 workers per gather, `random_page_cost` 1.1, `jit` on |
| Runs | warm-up 3, warm 20, cold 3 per query × engine × size; tenant `bench_0` |
| Free memory during the measure windows | at least 10.51 / 9.14 / 8.64 / 8.00 GiB at 1M / 10M / 100M / 300M (`min_over_time(node_memory_MemAvailable_bytes{job="node"}[<window>])`) |

## Results and observations

All numbers are from `summary.tsv` unless another source is named. "p50" is the median client time of the timed runs. Warm = 20 runs (19 for Postgres Q3 at 300M), cold = 3 runs, each after an engine restart and a dropped OS page cache. Every one of the 32 query × size × mode results had `same_answer = yes`.

**Warm p50 latency (ms)**

| Query | Engine | 1M | 10M | 100M | 300M |
| --- | --- | --- | --- | --- | --- |
| Q1 last hour | Postgres | 0.61 | 0.92 | 3.90 | 11.54 |
| | ClickHouse | 5.12 | 5.31 | 8.22 | 9.66 |
| Q2 top types, one day | Postgres | 1.57 | 12.22 | 100.2 | 367.2 |
| | ClickHouse | 4.72 | 5.48 | 9.29 | 13.09 |
| Q3 30 days per day | Postgres | 72.3 | 826.1 | 4,924.5 | 16,428.1 |
| | ClickHouse | 8.75 | 16.15 | 93.07 | 207.5 |
| Q4 lookup by id | Postgres | 0.36 | 0.45 | 0.83 | 0.90 |
| | ClickHouse | 5.05 | 8.26 | 17.01 | 23.03 |

**Who is faster, warm (Postgres p50 / ClickHouse p50; above 1 = ClickHouse faster)**

| Query | 1M | 10M | 100M | 300M |
| --- | --- | --- | --- | --- |
| Q1 | 0.12 | 0.17 | 0.47 | 1.19 |
| Q2 | 0.33 | 2.2 | 10.8 | 28.1 |
| Q3 | 8.3 | 51.2 | 52.9 | 79.2 |
| Q4 | 0.071 (Postgres 14× faster) | 0.054 (18×) | 0.049 (20×) | 0.039 (26×) |

**Cold p50 latency (ms), 300M**

| Engine | Q1 | Q2 | Q3 | Q4 |
| --- | --- | --- | --- | --- |
| Postgres | 23.79 | 987.9 | 16,674.3 | 9.55 |
| ClickHouse | 22.26 | 25.02 | 328.0 | 83.75 |

**Rows the engine looked at, 300M** (ClickHouse `read_rows` from `query_log`; Postgres: rows produced + removed by the scan nodes of `EXPLAIN ANALYZE`)

| Query | Rows matched | Postgres | ClickHouse |
| --- | --- | --- | --- |
| Q1 | 41,596 | 41,596 (index-only scan) | 352,256 |
| Q2 | 998,585 | 998,585 (bitmap heap scan) | 1,015,808 |
| Q3 | 30.47M | 300,000,000 (parallel seq scan) | 30,474,240 |
| Q4 | 1 | 1 | 163,840 |

**Disk** (`sizes.tsv`, `columns.tsv`)

| Size | Postgres total | Postgres B/row | ClickHouse total | ClickHouse B/row | Postgres / ClickHouse |
| --- | --- | --- | --- | --- | --- |
| 1M | 237 MB | 237 | 47.8 MB | 48 | 4.97× |
| 10M | 2.37 GB | 237 | 0.485 GB | 48 | 4.89× |
| 100M | 23.73 GB | 237 | 4.88 GB | 49 | 4.86× |
| 300M | 71.31 GB | 238 | 15.03 GB | 50 | 4.74× |

At 300M the Postgres total is heap 45.37 GB + primary key 14.33 GB + (tenant, occurred_at) index 11.59 GB; the indexes are 36 %. ClickHouse's columns are 14.65 GB compressed from 27.69 GB uncompressed (1.89×). The largest column is `event_id`: 4.68 GB compressed from 4.66 GB, which is no compression and 31 % of the table. `payload` is 2.71 GB from 8.09 GB (3.0×), and `tenant_id` + `type` together are 14.6 MB.

**What I saw**

1. **Q4:** Postgres stayed under 1 ms (0.36 → 0.90 ms) while the table grew 300×. ClickHouse grew from 5.05 to 23.03 ms, and its rows read grew from 8,192 to 163,840 for one row.
2. **Q1:** Postgres was faster up to 100M (3.90 vs 8.22 ms) and only lost at 300M, by 1.19× (11.54 vs 9.66 ms). ClickHouse read 8.5× more rows than Postgres at 300M (352,256 vs 41,596) and was still a little faster.
3. **Q2:** Postgres grew almost exactly with the matched rows (1.57 → 367 ms for 3.3k → 1M rows). ClickHouse went from 4.72 to 13.09 ms over the same range. The crossover was between 1M and 10M.
4. **Q3:** Postgres needed 16.4 s at 300M against 207.5 ms for ClickHouse. Each Postgres run read the whole heap: `read_bytes` 45.37 GB = the heap size, of which 43.83 GB came from outside `shared_buffers` (`os_read_bytes`). ClickHouse read 548.5 MB (uncompressed) of three columns.
5. **Postgres Q3 reads the disk even when "warm" from 100M on.** The NVMe delivered 427.9 GB during the 100M measure window and 1,260.0 GB during the 300M one (`increase(node_disk_read_bytes_total{job="node",device="nvme0n1"}[235s])` at 1796240052, `[561s]` at 1796264077), with a peak of 3.3 GB/s (`max_over_time(rate(node_disk_read_bytes_total{device="nvme0n1"}[15s])[561s:5s])`). Postgres' cold Q3 at 300M (16,674 ms) is only 1.5 % slower than warm (16,428 ms).
6. **Postgres' Q3 plan at 100M and 300M sorts instead of hashing.** The plan is Parallel Seq Scan → Sort → GroupAggregate under Gather Merge. The sort spilled to disk: an external merge of about 380 MB per process at 300M (5 processes), and 128 to 132 MB per process at 100M. `I/O Read Time` summed over the 5 processes was 37.4 s of a 17.5 s execution (`plans/300M-q3-pg-warm.json`). JIT compilation took 545 ms (summed).
7. **The 10M Q3 plan was a single process.** A Bitmap Heap Scan touched 183,503 heap pages (every page of the table), with an external-merge sort of 63.9 MB. It took 826 ms. That is slower per byte than the parallel seq scan at 100M: 1.54 GB in 0.826 s = 1.9 GB/s, against 15.1 GB in 4.92 s = 3.1 GB/s.
8. **Memory:**
   - ClickHouse's peak query memory (`memory_usage`, median per cell) was 7.9 to 21.2 MB everywhere.
   - Postgres' in-memory sort and hash nodes were small: Q2 hash aggregate 24 kB, Q1 quicksort 1.5 MB at 300M.
   - Its Q3 sorts went to disk instead (the `memory_bytes` column of `summary.tsv` for Postgres Q3 is that temp-file size, not RAM).
9. **Cold costs ClickHouse little on scans and more on lookups.** At 300M, Q3 +120 ms (207.5 → 328.0 ms) and Q2 +12 ms, but Q4 3.6× (23.03 → 83.75 ms; `os_read_bytes` 88.7 MB from disk for one row). For Postgres, cold costs most on Q2 (367 → 988 ms, 1.54 GB from disk) and Q1 (11.5 → 23.8 ms).
10. **Postgres Q2 at 300M had 334 ms of JIT time** (summed over 5 processes) in its 375 ms execution (`plans/300M-q2-pg-warm.json`), against 18 ms at 100M.

## Explanation

- **Q4: a B-tree against a sparse index.**
  - Postgres walks the primary-key B-tree (a few pages) and reads one heap page. The depth of a B-tree grows with log(rows), so 300× more rows changed the time by only 2.5× (0.36 → 0.90 ms). Some of that growth is pages that no longer stay in `shared_buffers`: at 300M the 14.3 GB primary key does not fit in 1.5 GB, and the warm runs read 32 kB from the OS per lookup (`os_read_bytes`).
  - ClickHouse has no index that points at one row. It keeps the tenant's granules (sorting key), then tests a bloom filter per 4 granules. With about 1 % false positives, the number of blocks that pass by mistake grows with the tenant's size: 163,840 rows read = 20 granules of 8192 for one real match at 300M. Its 5 ms floor at 1M is the HTTP request plus one granule.
  - This is the case the hypothesis expected ClickHouse to lose, and it lost every time.
- **Q1: both engines read only a little, so fixed costs decide.**
  - The index-only scan reads exactly the 41,596 matching index entries and never touches the heap (0 heap fetches, thanks to the vacuum). Its cost grows with the matched rows: 11.5 ms ≈ 0.28 µs per entry at 100M and 300M.
  - ClickHouse reads whole granules: 21 types × about 2 granules in the last day's partition. That is more rows, but two narrow, compressed columns, plus its ~5 ms request floor. ClickHouse only wins once Postgres has enough entries to walk (300M).
  - So a range that a covering index can answer is not where a row store breaks down.
- **Q2: the heap page is the unit of Postgres' work.**
  - `type` is not in the index, so every matching row costs a heap fetch, and the tenant's rows of one day sit on nearly every page of that day (Exact Heap Blocks 79,666 per process × 5 ≈ 400k blocks at 300M).
  - The time grows linearly with matched rows (0.30 to 0.47 µs per row from 1M to 300M). ClickHouse reads two columns of the same rows from contiguous, compressed blocks.
- **Q3: Postgres reads all of every row; ClickHouse reads three columns of 10 % of the rows.**
  - At 100M+ the 10 % tenant sits on every page, so the parallel seq scan reads the whole 45 GB heap: tenant, type, timestamps and payload, for 300M rows. It keeps 30M of them and parses `jsonb` for the value. Then it sorts 30M rows to group by day, and the sort spills to disk.
  - The heap is 7.6× the container's memory, so every run streams it from the NVMe again. 45.4 GB / 16.4 s = 2.8 GB/s is the disk, which is why warm and cold are almost the same.
  - ClickHouse prunes to the tenant with the sorting key (30.5M rows, 10 % of the table) and reads 548 MB of three columns. That is about 83× fewer bytes than Postgres' 45.4 GB, which matches the 79× latency gap.
- **Why my Q3 Postgres predictions were wrong in both directions.**
  - I assumed 1.5 GB/s from disk, and the NVMe gave 2.8 to 3.3 GB/s, so 100M and 300M were faster than predicted.
  - I assumed a parallel scan at 10M, and the planner chose a single-process bitmap heap scan plus an external sort, so 10M was slower than predicted.
  - The "jump" I expected between 10M and 100M (table stops fitting in memory) did not show as a jump: the change of plan to 4 workers at 100M hid it.
- **ClickHouse's own growth.** ClickHouse's time grows much more slowly than the data: Q3 ×23.7 (8.75 → 207.5 ms) for ×300 rows, Q2 ×2.8. Below about 10M its time is mostly the fixed cost of a request, which is why it loses Q1 and Q2 at 1M.

## Status of each claim

| Claim | Status |
| --- | --- |
| Postgres is faster at Q4 at every size (14× to 26×) | Observed |
| Postgres Q4 stays under 1 ms up to 300M | Observed |
| ClickHouse's Q4 growth comes from bloom-filter false positives growing with the tenant | Inferred (rows read grow 8,192 → 163,840; not traced granule by granule) |
| Postgres Q4 growth is partly index pages falling out of `shared_buffers` | Inferred (`os_read_bytes` 32 kB per warm lookup at 300M) |
| ClickHouse wins Q2 from 10M on and Q3 at every size; 28× and 79× at 300M | Observed |
| Q1 is a near tie, with Postgres faster up to 100M | Observed |
| Postgres Q3 at 100M+ is disk-bound even warm | Observed (1,260 GB read from the NVMe in the 300M window; cold within 1.5 % of warm) |
| Postgres Q3 sorts spill to disk (external merge) | Observed (plans) |
| JIT is a large part of Postgres' Q2 at 300M | Likely, not verified (334 ms is a sum over 5 processes; not re-run with `jit=off`) |
| Postgres' Q1 `read_bytes` (161 MB for 41,596 index entries at 300M) | Not resolved: `Shared Hit Blocks` counts every buffer access, not distinct pages, and 19,676 accesses for ~150 leaf pages is not explained by the plan |
| Both engines returned the same answers | Observed (32 of 32) |

## Prediction vs observation

1. "**Disk size.** ClickHouse uses 3 to 5× less disk than Postgres at every size (≈ 50 vs ≈ 210 B/row). A third of Postgres' size is its two indexes." **Matches.** 4.74× to 4.97×; 237 vs 48 to 50 B/row (Postgres 13 % above my estimate); indexes 36 %. The compression ratio was 1.89×, below the 2 to 3× I guessed in the maths.
2. "**Q4 point lookup: Postgres wins at every size.** ... About 0.3 to 1 ms warm ... About 5 ms at 1M ... about 20 to 50 ms at 300M ... Ratio: 10× at 1M, 30 to 100× at 300M ... Cold: ... a few ms ... ClickHouse ... 100 ms or more at 300M." **Mostly matches.** Postgres 0.36 to 0.90 ms; ClickHouse 5.05 ms and 23.03 ms. The ratio was 14× and 26× (my 300M range was too high), and ClickHouse cold at 300M was 83.75 ms, below "100 ms or more". Postgres cold was 9.55 ms ("a few ms": a bit slower than I thought).
3. "**Q1 last hour: close.** ... Postgres ... About 0.5 ms at 1M ... 10 to 25 ms at 300M ... ClickHouse ... 170k to 340k rows ... About 4 to 10 ms at every size ... The crossover is around 100M, and ClickHouse is 2 to 3× faster at 300M." **Partly.** The single numbers match (0.61 ms, 11.54 ms, 5.12 to 9.66 ms, 352k rows). But at 100M Postgres was still 2.1× faster, and at 300M ClickHouse led by only 1.19×.
4. "**Q2 last day: ClickHouse wins from 10M on.** ... about 2 ms, 20 ms, 200 ms, 600 ms ... ClickHouse ... about 5 to 15 ms ... Ratio at 300M: 50 to 100×." **Partly.** ClickHouse won from 10M on (2.2×) and took 13.09 ms at 300M. Postgres was 0.5 to 0.8× of my numbers (1.57, 12.2, 100, 367 ms), so the ratio was 28×, not 50 to 100×.
5. "**Q3 30 days: the biggest gap, with a jump.** ... 9 s at 100M and ... 28 s at 300M ... About 40 to 80 ms and 0.3 to 0.6 s ... ClickHouse ... About 60 to 150 ms at 300M, under 20 ms at 1M ... Ratio: around 5× at 1M, more than 100× at 100M and 300M." **Wrong in the details, right in the direction.** It was the biggest gap. But:
   - Postgres took 4.9 s and 16.4 s (the disk was faster than I assumed) and 826 ms at 10M (a slower plan);
   - ClickHouse took 207.5 ms at 300M (slower than my range);
   - the ratio was 8.3×, 51×, 53× and 79×, never above 100×;
   - the jump came between 1M and 10M, not between 10M and 100M.
6. "**Postgres degrades linearly with rows looked at, not with rows matched.** ... its time per row looked at should stay within about 3× across sizes ... From there it is disk-bound: time ∝ table bytes ... ClickHouse's time should grow much more slowly than the matched rows." **Partly.**
   - Q2 stayed within 1.6× (0.30 to 0.47 µs per row).
   - Q1 within 2.3× from 10M on (it was 14× higher at 1M, where fixed costs dominate).
   - Q3 at 100M+ was proportional to the table bytes (2.8 to 3.1 GB/s).
   - ClickHouse grew ×2.8 (Q2) and ×23.7 (Q3) for ×300 rows.
7. "**Memory is not the difference for these queries.** ClickHouse's peak query memory stays below about 100 MB ... Postgres' reported hash / sort memory stays below 1 MB ... The real memory difference is how much of each table the 6 GB can cache." **Partly.**
   - ClickHouse 7.9 to 21.2 MB: matches.
   - Postgres' Q1 sort used 1.5 MB at 300M, and its Q3 sorts spilled about 1.9 GB to temp files at 300M: wrong.
   - The caching point matches: only Postgres read the disk while warm.
8. "**Cold vs warm.** ClickHouse cold adds ... tens of ms up to a few hundred ms at 300M. Postgres cold matters most for Q2 (... 1 to 3 s). It matters little for Q3 at 100M+." **Matches.** ClickHouse +12 to +120 ms at 300M; Postgres Q2 cold 988 ms; Q3 cold +1.5 %.

"What I expect NOT to change: the answers ..., and Postgres' Q4 latency." **Partly.** The answers matched at every size. Postgres' Q4 latency did change, 2.5× (0.36 → 0.90 ms), though it stayed under 1 ms.

## Verdict on the hypothesis

**Confirmed with corrections.**

- ClickHouse lost every point lookup (14× to 26× slower, 23 ms at 300M) and won the scans and aggregations by more as the table grew. Q2 went from 0.33× to 28×, and Q3 from 8.3× to 79×.
- Postgres' time did grow linearly with the rows or bytes it had to look at: Q2 per matched row, Q3 per byte of heap.
- **Correction 1:** "scans" is too broad. A narrow range that a covering index answers (Q1) stays as fast in Postgres as in ClickHouse up to 300M. What decides is how many rows × how many bytes per row the row store has to visit, not the table size.
- **Correction 2:** ClickHouse has a floor of about 5 ms per query, so at 1M it also loses Q1 and Q2.

The purpose is met: I can now explain with numbers why the dashboard belongs on ClickHouse (wide aggregations: 79× at 300M, and Postgres reads all 45 GB every time). I can also say where Postgres stays better: lookups by key, and narrow index-covered ranges.

## Limitations

- **One machine.** Both engines share one NVMe, one memory bus and the Docker port forwarding. The numbers are relative, not what a dedicated server would give.
- **Synthetic data.** Random UUIDs, values and offsets compress badly (1.89× overall). Real events, with repeated payload shapes and ordered ids, would make ClickHouse smaller and probably faster. Postgres would hardly change (it does not compress rows this small).
- **One tenant, the heaviest** (10 % of rows). A small tenant changes the picture: Postgres' Q3 would still read the whole heap if the planner keeps the seq scan, while ClickHouse would read less.
- **Heap order.** The Postgres heap is four time-ordered runs (one per size step), not one. This mostly affects Q1 and Q2 locality.
- **Settings.**
  - Postgres ran with `jit` on (default), and its Q3 plan sorted 30M rows with an on-disk merge; a hash aggregate or more `work_mem` might be faster.
  - ClickHouse Q1 to Q3 ran without `FINAL`, as the data has no duplicates.
  - Neither engine was tuned beyond the planned settings.
- **Few cold runs.** Only 3 cold runs per cell, so the cold numbers are medians of 3.
- **Measurement quirks.**
  - Postgres' `read_bytes` counts buffer accesses (a page read twice counts twice), so it is comparable across sizes but not as "bytes" against ClickHouse.
  - `memory_bytes` for Postgres Q3 is the size of a disk sort, not RAM.
- **Load times.** The 300M Postgres index build time is invalid (the machine slept), and the load steps of the two engines are not comparable: ClickHouse generates rows, Postgres copies them from ClickHouse.

## Cost

- **Disk.** 300M events cost 71.3 GB in Postgres and 15.0 GB in ClickHouse (4.7×). A third of Postgres' cost is the two indexes that make Q1 and Q4 fast.
- **The dashboard query in Postgres.** Q3 at 300M costs 16 to 17 s and a full 45 GB read from disk per run, so ten users opening the 30-day chart is 450 GB of disk reads. In ClickHouse the same chart costs 0.2 s and 0.55 GB of column data from cache.
- **The lookup in ClickHouse.** Q4 costs 23 ms warm (35 ms p95) and 84 ms cold at 300M, against Postgres' 0.9 ms. That is well inside the 200 ms API target, but 26× slower.
- **Load.** At 100M, the Postgres load (`COPY` 255 s + indexes 178 s + vacuum 29 s = 462 s) took about 4× ClickHouse's generate + insert (108 s), with the caveat above.

## Takeaways

1. A dashboard aggregation over many rows belongs in a column store: the cost there grows with the columns and rows the query needs, not with the table.
2. Choose by "rows × bytes the engine must visit", not by table size. A covering index keeps a narrow range fast in Postgres even at 300M rows.
3. ClickHouse has a per-query floor of about 5 ms. Many tiny queries (for example one per widget or per id) add up, so batch them.
4. Point lookups by id in ClickHouse work (23 ms at 300M with a bloom filter), but their cost grows with the tenant's size. If lookups become a hot path, they need a key-value store or the id in the sorting key, not a bigger bloom filter.
5. A row store's analytic queries fall off a cliff once the table is bigger than its memory: every run becomes a full disk read. Size memory (or pre-aggregate) before that point.
6. For any benchmark:
   - database containers must not swap;
   - after a bulk load, check that maintenance (VACUUM) really ran;
   - check that "random" columns are actually independent.

   Each of these broke a run here.
