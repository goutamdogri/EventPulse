# W7 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

ADR 0009 chose the sort key `(tenant_id, type, occurred_at, event_id)` for `events_raw` from the dashboard's queries, and calls it a hypothesis that W7 should check. I want to measure:
- what a query that does not pin the tenant really reads;
- whether a query that pins only the type gets any help from the index;
- what each of three fixes buys and costs: a minmax skipping index, a projection sorted by time, and a key with the hour first.

With the numbers I can decide whether operator or global queries (all tenants, a time range) need their own structure, and which one, or whether they should be served elsewhere (Path A's rollups). I can also check that the key really serves the tenant-scoped queries it was designed for.

## Hypothesis

A query that filters on a column not in the leading ordering key scans most of the table.

The mechanism I think is behind it:

- **Partition pruning.** The day partition cuts a time-range query down to the days it covers.
- **The primary index needs the leading column.** Inside a day the index can only narrow by the leading key column. Without `tenant_id` every tenant's range may hold matching rows, so the whole day is read.
- **A filter on `type` alone** can skip a granule only if its key range proves no match. With 1,000 interleaved tenants almost every granule contains `type_0`.
- **A minmax index on `occurred_at`** helps only where the data is clustered by time inside a granule. That holds for the few huge (tenant, type) groups, and not for the many small ones.
- **A projection sorted by time** and a key with the hour first both make the global hour query read about one hour. The hour-first key makes the long tenant+type query read a slice of every hour instead of one range per day. The projection costs a second copy of the rows.

## Predictions (written before the run)

### Numbers used below

- **Table:** 50M rows over 30 day partitions = 1.67M rows per day ≈ 203 granules of 8,192 rows. Total about 6,100 granules.
- **Tenant skew:** a tenant is pow(u, 3) x 1,000, so `bench_0` = P(u < 0.1) = **10 %** of the rows: 167,000 per day ≈ 20 granules.
- **Type skew:** a type is pow(u, 2) x 21, so `type_0` = P(u < 0.218) = **21.8 %**.
- **Answer sizes:**
  - newest hour, all tenants: 69,000 rows (8.5 granules);
  - `bench_0` in that hour: 7,000 rows;
  - `bench_0` + `type_0` over 30 days: 1.09M rows (36,000 per day ≈ 4.4 granules per day).
- **Parts:** I assume merges leave about one part per day. More parts add a few granules per query.

### 1. read_rows per query and variant

| Query | base | minmax | proj | timekey |
|---|---|---|---|---|
| q1 `bench_0`, newest hour | ≈ 120k to 170k (the tenant's whole day: 21 types, each with its hour in 1 to 2 of only 20 granules) | ≈ 80k to 150k (prunes inside the big types only) | ≈ 70k to 90k (the planner picks the projection: ~9 granules of the hour vs ~20) | **≈ 8k to 20k** (the hour, then the tenant inside it) |
| q2 all tenants, newest hour | **≈ 1.67M** (the whole day, 24x the answer) | ≈ 1.55M to 1.67M (about 5 % of the rows are in groups big enough for minmax to prune) | **≈ 70k to 90k** (projection) | **≈ 70k to 90k** |
| q3 `type_0` all tenants, newest day | ≈ 1.2M to 1.67M (generic exclusion skips little) | the same | the same (the projection's time order does not help a whole-day filter) | ≈ 1.67M |
| q4 `bench_0` + `type_0`, 30 days | **≈ 1.1M to 1.3M** (one range per day, nearly all matching rows) | the same | the same (projection not chosen) | **≈ 6M to 12M** (1 to 2 granules in each of 720 hours: 5 to 10x base) |

So:
- The bad case is q2 on base: **about 20 to 25x more rows than an hour-aware layout**, and about **24x the rows it returns**.
- The minmax index **does not fix it** (under 10 % fewer rows).
- The projection and the hour-first key both fix it.
- The hour-first key **costs q4 5 to 10x**.
- Nothing in this design fixes q3. That would need type first, or a projection by type.

### 2. Latency

Warm queries on 4 CPUs, so time follows rows read:
- q2 base ≈ **20 to 60 ms**; q2 with the projection or the hour-first key ≈ **3 to 10 ms**.
- q4 hour-first ≈ **3 to 8x** q4 base.

Absolute times are small at this size. The ratios are the result.

### 3. Storage and write cost

- **base:** ≈ 25 to 35 B per row ≈ **1.2 to 1.7 GB** (mostly the random UUIDs, the values and the payload).
- **minmax:** + under 1 MB.
- **timekey:** within ± 10 % of base.
- **proj:** `projection_bytes` ≈ **the size of base again** (0.9 to 1.2x), so ≈ 2x in total. Its INSERT takes **1.5 to 2x** base's time, and its merges ≈ 2x.

### 4. Plans

The EXPLAIN files show "Granules" under PrimaryKey:
- base q2 keeps all granules of the newest day (≈ 203 of 203 per day kept after the partition step);
- timekey q2 keeps ≈ 9 to 12;
- the proj files show the projection chosen for q1 and q2 (`projections` = `…by_time` in `summary.tsv`) and not for q3 and q4.

### What I expect NOT to change

- `result_hash` and `result_rows`: the same for every variant of a query, since it is the same data.
- base and minmax q1, q3 and q4: within ± 10 % of each other.
- The current key stays the best for q4. It was designed for that access pattern.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | the running `ep-clickhouse` container (4 CPUs, 6 GB unless `CH_CPUS` / `CH_MEM` say otherwise), driven by `clickhouse-client` in the container. Nothing CPU-pinned |
| Data              | 50M rows per table, the same rows in every table: 1,000 skewed tenants, 21 skewed types, 30 days, day partitions, generated in ClickHouse from hashes of the row number |
| Variants          | base `(tenant_id, type, occurred_at, event_id)`; minmax = base + minmax index on `occurred_at`; proj = base + projection `ORDER BY occurred_at`; timekey `(toStartOfHour(occurred_at), tenant_id, type, occurred_at, event_id)`. Plain MergeTree |
| Sysctls           | none changed |
| Queries           | q1 tenant + hour, q2 all tenants + hour, q3 type + day, q4 tenant + type + 30 days; 2 untimed + 10 timed runs each, warm, `use_query_cache = 0` |
| Matrix            | 4 variants x 3 repeats = 12 tables, one at a time, about 25 to 45 min |
| Dashboard         | [W7 - Bad ordering key.json](../../../../infra/observability/dashboards/stage-4/W7%20-%20Bad%20ordering%20key.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the container and the disk, writes `env.txt` and creates `eventpulse_w7`.
2. Per repeat and variant: create, load, wait for merges, record sizes and write costs, save `EXPLAIN indexes = 1` (first repeat), run the queries, read their costs from `system.query_log`, drop.
3. I will quote medians of the 3 repeats of each query's median server time, and read_rows / marks (identical between repeats, since the data is the same).
4. Criteria for discarding a run, decided now:
   - status not `OK` (including `MERGES_RUNNING`: merges not settled before the queries).
   - `result_hash` differing between variants of the same query.
   - other queries on the server during the query window (panel 4.2), or disk reads in a warm query window (panel 3.5).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
