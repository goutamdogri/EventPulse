# W10 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

ADR 0009 partitions `events_raw` by day "for lifecycle", and says late data lands in old partitions and creates small parts there, to be checked by W10. I want to measure, with the same data in hour, day and month partitions and a sink-like stream of small batches with 5 % late events:
- how many parts each insert creates, how high the part count climbs, and how much merging it causes;
- what the partitioning does to three typical queries (the dashboard's tenant + hour, an all-tenant day, a tenant over 30 days);
- what removing the oldest day costs in each case.

With the numbers I can decide whether day partitions are the right choice for `events_raw`, or whether the retention and query needs would justify finer or coarser ones. I can then fill in ADR 0009's partition row with measured part counts and costs.

## Hypothesis

- **Hour partitions create too many parts.** A batch with a few late events touches dozens of hourly partitions, so it writes dozens of tiny parts, the total part count and the merge work explode, and a wide query has to open hundreds of parts. The queries that filter on the tenant gain nothing from it.
- **Month partitions make removing data clumsy.** Late data is harmless (it lands in the same partition), but dropping one day becomes a mutation that rewrites a month of parts. A time-only query also scans the whole month's data.
- **Day partitions are the middle**: a handful of parts per insert, day-sized drops for free, and the same query speed as the others for the tenant queries.

## Predictions (written before the run)

### Numbers used below

| Item | Value |
|---|---|
| Base | 20,000,000 rows over 30 days = 666,667 per day = 27,778 per hour; `bench_0` about 10 % |
| Month partitions | October: 3 days = 2,000,000 rows; November: 27 days = 18,000,000 rows |
| Base insert | 10 blocks of 2M rows; each block writes one part per partition it covers |
| Live | 300 inserts x 2,000 rows = 600,000 rows; 1,900 in the newest hour and 100 late per insert |
| Lateness | `pow(u, 3) x 168 h`: 18 % under 1 h, median 21 h, at most 7 days (all in November) |
| Distinct partitions per live insert | simulated with the same distribution: hour about 57, day about 7.1, month 1 |

### 1. Base load

| Variant | Parts written | Parts after merges |
|---|---|---|
| hour | 10 x 720 = 7,200 | about 720 (one per hour) |
| day | 10 x 30 = 300 | about 30 |
| month | 10 x 2 = 20 | 2 to 6 |

`base_insert_ms`: hour 2 to 5 times day (7,200 parts of about 2,800 rows each, every part with its own files); month about the same as day. `pk_bytes` (primary index in memory) about the same in all variants (it grows with granules, not with parts), slightly higher for hour (a partly filled last granule per part).

### 2. Live inserts

| Variant | `parts_per_insert` | `new_parts` | `insert_p50_ms` | `live_s` | `peak_parts` (table) |
|---|---|---|---|---|---|
| hour | about 57 | about 17,000 | 5 to 10x day | 5 to 10x day | 1,500 to 5,000 |
| day | about 7 | about 2,100 | about 20 to 60 ms | 10 to 30 s | 50 to 200 |
| month | 1 | 300 | slightly below day | slightly below day | 10 to 40 |

`peak_parts_in_partition`: about the same in every variant (20 to 100). The newest partition gets one part per insert in every case, and it is the merges there that decide the maximum. So `delayed_inserts` = 0 everywhere: hour partitions spread the parts over many partitions instead of piling them into one.

`merges`: hour about 10x day in count (thousands of tiny merges), each merging tens of rows to a few thousand. `merged_rows` of the same order in all three (1 to 5 times the 600,000 live rows), unless the month variant merges a new part into its 18M-row November part, which would rewrite 18M rows. `settle_s`: hour the longest.

### 3. Queries (settled)

| Query | hour | day | month |
|---|---|---|---|
| q1 tenant, newest hour | 1 partition, about 60k rows read (bench_0's ~2,800 base rows + ~57,000 live rows in that hour) | the same rows, 1 partition | the same order: the primary index still finds bench_0's range per type |
| q2 all tenants, newest day | 24 partitions, about 1.24M rows (667k base + 570k live) | 1 partition, the same 1.24M rows | the whole November partition: about **18.6M rows**, 15x more, so p50 about 10x slower (the time is the third key column, no tenant: nothing narrows it inside the partition) |
| q3 tenant, 30 days | about 2.06M rows from **about 720 parts** | the same rows from about 30 parts | the same rows from 2 to 6 parts |

q1 latency about equal in all (a few ms). q3: hour 1.5 to 3x day (per-part overhead of about 720 index lookups and file opens), month about equal to day. `result_hash` identical across variants for each query.

Right after the live inserts (unsettled) the same shape with more parts: hour's q1 and q2 open the extra tiny parts of the newest hour and the late hours, so `selected_parts` several times the settled value. Latency rises most for hour.

### 4. Removing the oldest day

| Variant | Method | `drop_ms` | Rewritten |
|---|---|---|---|
| hour | 24 x DROP PARTITION | 50 to 300 ms (24 statements) | nothing |
| day | 1 x DROP PARTITION | under 50 ms | nothing |
| month | ALTER TABLE ... DELETE | 1 to 10 s | the October parts: about 2,000,000 rows read, 1,333,333 written back (about 100 MB) |

In every variant `rows_before - rows_after` = the 666,667 rows of 2026-10-29 (no late row is that old).

### What I expect NOT to change

- The answers (`result_rows`, `result_hash`) between variants.
- q1's latency between day and month (the sort key does the work).
- Delayed and rejected inserts, failed queries: 0.

## Setup (planned)

| Item | Value |
| ---- | ----- |
| Server | the running `ep-clickhouse` container (4 CPUs, 6 GB unless `CH_CPUS` / `CH_MEM` say otherwise), driven by `clickhouse-client` in the container. Nothing CPU-pinned |
| Tables | events_raw's columns (no Kafka columns) and sort key `(tenant_id, type, occurred_at, event_id)`, plain MergeTree; partitioned by hour, day or month |
| Data | 20M base rows over 30 days, the same rows in every table (hashes of the row number), then 300 live inserts of 2,000 rows with 5 % late rows |
| Sysctls | none changed |
| Queries | q1 tenant + newest hour, q2 all tenants + newest day, q3 tenant + 30 days; 2 untimed + 10 timed runs, warm, `use_query_cache = 0`; once unsettled, once settled |
| Lifecycle | remove 2026-10-29: DROP PARTITION (hour x 24, day x 1) or ALTER DELETE (month) |
| Matrix | 3 variants x 3 repeats = 9 tables, one at a time, about 45 min |
| Dashboard | [W10 - Partition granularity.json](../../../../infra/observability/dashboards/stage-4/W10%20-%20Partition%20granularity.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the container and the disk, writes `env.txt` and creates `eventpulse_w10`.
2. Per repeat and variant: create; base load and settle; live inserts with the part sampler on; queries; settle; queries; remove the oldest day; drop.
3. I will quote medians of the 3 repeats: part counts and merge numbers from `live.tsv` and `tables.tsv`, each query's median server time and its read_rows / selected_parts from `summary.tsv`, and `drop_ms` from `lifecycle.tsv`.
4. Criteria for discarding a run, decided now:
   - status not `OK` (including `MERGES_RUNNING`: a settle gave up before the merges stopped, so the settled queries ran on unsettled data).
   - `result_hash` differing between variants for the same query and state.
   - other queries or inserts on the server during the run (panel 4.2), or a failed query (panel 4.1).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
