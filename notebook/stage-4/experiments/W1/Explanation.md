# W1 Experiment explanations

Status: PRE-RUN. Written 2026-12-02 before any measured run. The sections after the marker are appended after the experiment.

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
