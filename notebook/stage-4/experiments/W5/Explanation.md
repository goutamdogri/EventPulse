# W5 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what happens to EventPulse when a column that should have a few values, the event `type`, gets hundreds of thousands or millions of them. That is a realistic accident: a client puts a user id, a URL or a timestamp into `type`. The processor keeps one aggregate per (tenant, type, window), and ClickHouse stores `type` as `LowCardinality` and puts it second in the sort key. Both choices assume few types. I want to see where each assumption breaks, and how badly:
- **Processor:** memory, checkpoint cost, output volume, and whether the key bound (`PROCESSOR_MAX_KEYS_PER_PARTITION`) protects it and what it costs in correctness.
- **ClickHouse:** column size, query latency, memory and merges.

With the numbers I can decide three things:
- whether the default bound of 1,000,000 entries is sensible on this machine;
- whether `type` should stay `LowCardinality` and stay in front of `occurred_at` in the sort key (ADR 0009 calls both a hypothesis to be confirmed by W5);
- why a per-tenant limit on distinct types (Stage 5) is needed on top of the global bound.

## Hypothesis

Millions of distinct tenants, types or key values blow up processor memory and ClickHouse aggregation memory, and can make a naive ordering key worthless.

The mechanism I think is behind it:

- **Processor state.** The state holds one entry per (tenant, type, window spec, window start). With few types the same entries are updated again and again. With many types nearly every event creates entries in 7 windows (one 1m, one 1h, five 5m_s1m), so state, memory and the checkpoint (the whole state, every 5 s, on the event loop) grow with distinct keys.
- **Output.** The processor emits one record per window key (early updates at most once per second per window, then a final). So the number of output records also follows the keys, not the events.
- **The bound.** When the state reaches `PROCESSOR_MAX_KEYS_PER_PARTITION`, new keys are refused and sent to the side output (`state_limit`). Memory stops growing, and Path B undercounts.
- **LowCardinality.** The dictionary of a `LowCardinality` column is about as large as the column itself when nearly every value is distinct, so it stops saving space and adds work.
- **Sort key.** With `(tenant_id, type, occurred_at)`, a time-range query can skip data only inside each type. With millions of types each type has a few rows, every granule spans the whole day, and the time filter no longer skips anything.
- **ClickHouse GROUP BY.** GROUP BY and `uniqExact` keep one entry per distinct value, so their memory grows with cardinality.

## Predictions (written before the run)

### Processor half

Numbers used below: 5,000 events/s for 120 s = 600,000 events. Event time runs 6x, so one event-minute = 10 s of wall clock = 50,000 events, and the run covers 20 event-minutes (all inside the 1h window [00:00, 01:00)). Distinct types among n events drawn from a pool of C: C x (1 - e^(-n/C)).

| Level | per 1m window (50k events) | per 5m window (250k) | in the run (600k) |
|---|---|---|---|
| 100 | 100 | 100 | 100 |
| 10k | 9,930 | 10,000 | 10,000 |
| 30k | 24,300 | 30,000 | 30,000 |
| 1M | 48,800 | 221,000 | 451,000 |

Live windows per key: 1m about 3 (2 kept for lateness, ≈ 130 s / 60 s, plus the open one, partly filled). 5m_s1m: 5 open ones (filled for 1 to 5 minutes) plus about 2 kept. 1h: 1.

1. **State entries at the end of the stream** (`max_state_entries`):

   | Level | 1m | 5m_s1m | 1h | Total |
   |---|---|---|---|---|
   | 100 | ≈ 300 | ≈ 700 | 100 | **≈ 1,100** |
   | 10k | ≈ 30,000 | ≈ 70,000 | 10,000 | **≈ 110,000** |
   | 30k | ≈ 70,000 | ≈ 205,000 | 30,000 | **≈ 310,000** |
   | 1M/5M (no bound) | ≈ 140,000 | 5 open (49k + 95k + 139k + 181k + 221k = 686k) + 2 kept (440k) ≈ 1.1M | 451,000 | **≈ 1.7M (1.5 to 2.4M)** |
   | 1M (bound 1M) | | | | **exactly 1,000,000** (flat once reached) |

   For the 1M level the state passes 1,000,000 around event-minute 5, so **`first_reject_s` ≈ 40 to 60 s**.

2. **Memory.** `ep_processor_state_bytes_estimate` = entries x (360 B + 2 x key length, keys of about 40 characters) ≈ **450 B per entry**: 100 ≈ 0.5 MB, 10k ≈ 50 MB, 30k ≈ 140 MB, 1M ≈ 430 MB, 1M/5M ≈ 750 MB.
   - Baseline at every level: the dedup index (600,000 ids at the end, the same everywhere) and Node itself, about **250 to 350 MB RSS** at 100.
   - Heap grows by **1 to 2x the estimate** above that baseline: 10k + 50 to 100 MB, 30k + 150 to 300 MB, 1M + 0.4 to 0.9 GB, 1M/5M **+ 0.8 to 1.6 GB**.

3. **The bound protects memory and costs correctness.**
   - 100, 10k, 30k and 1M/5M: zero rejections, and reference - Path B = 0 for every spec.
   - 1M: after `first_reject_s` the processor needs about 1.7M entries but has 1M, so a large share of new windows is refused. My guess: **10 to 40 %** of the run's counts missing from Path B, more in 5m_s1m than in 1m, and **`side_state_limit` = 30 to 70 % of the events** (an event is sent to the side output if any one of its 7 windows is refused).
   - The heap stays flat at the 1M-entry level instead of growing to the 1M/5M size.

4. **Output amplification** (`emits_per_event`). Early records per second ≈ distinct types per second x 7 windows; finals ≈ (1m + 5m windows ending per event-minute) / 10 s:
   - 100: 100 x 7 = 700/s + 20/s ≈ **0.15 per event**
   - 10k: 3,900 distinct types/s x 7 = 27,500/s + 2,000/s ≈ **6 per event**
   - 30k: 4,600 x 7 = 32,000/s + 5,400/s ≈ **7.5 per event**
   - 1M/5M: ≈ 5,000 x 7 = 35,000/s + 27,000/s ≈ **12 per event**
   - 1M: fewer windows exist after the bound, so **5 to 9 per event**

   The jump happens between 100 and 10k types, not between 10k and 1M: once almost every event in a second has a different type, each extra type adds nothing to the early records.

5. **Checkpoints.**
   - At 100 types the blob is mostly the dedup ids: **10 to 25 MB** gzip at the end, **0.2 to 0.8 s** per checkpoint on average (growing over the run).
   - 30k adds about 10 to 20 MB.
   - 1M: **35 to 70 MB** and **2 to 6 s** per checkpoint.
   - 1M/5M: **50 to 100 MB** and **3 to 10 s**, so most of every 5 s interval is spent checkpointing.

6. **Does the processor keep up?**
   - 100, 10k and 30k: yes. `max_lag` under a few thousand records, `drain_s` under 5 s, CPU **20 to 60 %** (more with more emits).
   - 1M and 1M/5M: **no**. Checkpoints plus 35,000 to 60,000 records per second saturate one core (`cpu_pct` ≈ 100), the lag grows to **tens of thousands to a few hundred thousand records**, and `drain_s` is **10 s to 2 min**.
   - The sink needs **1 to 3 min** (`sink_drain_s`) to store the 1M/5M output (about 7M records during the stream, plus about 1.7M finals from the final flush).

   This is the prediction I am least sure of: if checkpoints are much faster than I think, the 1M levels might keep up at 5,000/s.

### ClickHouse half

Numbers used below: 10M rows, one tenant, 7 day partitions of 1.43M rows (175 granules of 8,192 rows each). Distinct types: 20 → 20; 100k → 100,000; 10M → 6.3M (about 1.4M per day).

7. **The type column on disk** (`type_bytes`, compressed; for comparison the whole table is about 300 to 450 MB, mostly the random UUIDs, values and timestamps):

   | Types | lc | str | hourkey (String) |
   |---|---|---|---|
   | 20 | < 1 MB | < 1 MB | < 2 MB |
   | 100k | 10 to 30 MB | 10 to 30 MB, about the same as lc | similar to str |
   | 10M | **larger than str**, by 10 to 50 % | 40 to 70 MB | similar to str |

   - At 20 types every variant is tiny, because sorted runs compress to almost nothing.
   - At 10M, lc's dictionaries hold nearly every string once, and the per-row numbers come on top.

8. **INSERT and merges.**
   - At 20 types all variants insert in about **3 to 8 s**.
   - At 10M, **lc is the slowest and uses the most memory** (it builds dictionaries per block and rebuilds them in every merge): 1.5 to 3x str's INSERT time, and higher `merge_peak_mem_bytes`.
   - The number of merges is similar for all variants (it depends on the parts, not on the values). The merge time and bytes follow the table size.

9. **Q1, count per minute over the newest hour** (`read_rows`; the hour has about 60,000 rows):
   - lc / str at 20 types: each type has ~8.7 granules in the day, and the hour is in 1 or 2 of them, so **≈ 160k to 330k rows** read.
   - lc / str at 100k and 10M types: no granule can be skipped by time, so **≈ 1.43M rows** read (the whole day), about **5 to 9x** more than at 20 types, and slower in proportion.
   - hourkey: **≈ 60k to 80k rows** at every cardinality. This is the "naive ordering key becomes worthless" part.

10. **Q2, top types over a day.** Every variant reads the whole day, ≈ 1.43M rows.
    - Memory follows the distinct types: **a few MB** at 20, **5 to 20 MB** at 100k, **80 to 250 MB** at 10M.
    - Latency: about **5 to 20 ms** at 20, **100 to 400 ms** at 10M.
    - lc is a little faster than str at 20 types (it groups by small numbers), and the same or slower at 10M.

11. **Q3, one type over 7 days** (`type_7`):
    - lc / str at 20 types read that type's ≈ 500,000 rows. At 100k / 10M they read about one granule per day, **≈ 57,000 rows**.
    - hourkey must look into each of the 168 hours: **≈ 1.4M rows or more** at every cardinality.
    - So the key that fixes Q1 makes Q3 **10 to 25x** worse at high cardinality. The sort key is a trade-off, not a free fix.

12. **Q4, uniqExact(type) over 7 days.** It reads all 10M rows.
    - Memory: tiny at 20, **5 to 15 MB** at 100k, **200 to 500 MB** at 10M (about 6.3M hashed values).
    - Latency: **0.5 to 2 s** at 10M. Close to the container's memory guard (6 GB x 0.9), but under it.

### What I expect NOT to change

- Correctness below the bound: reference - Path B = 0 at 100, 10k, 30k and 1M/5M.
- The dedup index size: the same 600,000 ids at every level.
- ClickHouse's answers: the same counts for every variant at the same cardinality. The rows are generated from hashes of the row number, so every variant holds exactly the same rows, sorted and stored differently.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | proc: `services/processor/dist/main.js` (one instance, 1 source partition) and `sink-clickhouse` (roles raw + agg), spawned by the bench through `tests/stream/src/pipeline.ts`; processor on port 8042. ch: the running `ep-clickhouse` container (4 CPUs, 6 GB unless `CH_CPUS` / `CH_MEM` say otherwise). Nothing CPU-pinned |
| Processor config  | out-of-orderness 10 s, lateness 2 min, `EARLY_EMIT=true` at 1 s, `CHECKPOINT_INTERVAL_MS=5000`, `TIMER_TICK_MS=200`, `LAG_POLL_MS=1000`, dedup on, `MAX_PENDING_EMITS=100000`; `PROCESSOR_MAX_KEYS_PER_PARTITION` 1,000,000 (5,000,000 for `1M/5M`) |
| Sysctls           | none changed |
| Route / generator | no HTTP. proc: a paced Kafka producer in the bench, 5,000 events/s for 120 s, one tenant, type uniform from a pool of 100 / 10k / 30k / 1M, event time 6x, up to 2 s of disorder. ch: `INSERT ... SELECT FROM numbers(10M)` in ClickHouse, one tenant, 20 / 100k / 10M types, 7 days |
| Matrix            | proc: 5 levels x 3 repeats = 15 runs (~45 min + drain). ch: 3 variants x 3 cardinalities x 3 repeats = 27 tables, 4 queries x (2 + 10) runs each (~40 min) |
| Storage           | proc: the e2e test databases. ch: the database `eventpulse_w5`, one table at a time |
| Dashboard         | [W5 - Cardinality explosion.json](../../../../infra/observability/dashboards/stage-4/W5%20-%20Cardinality%20explosion.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, the port and 6 GB of free memory, builds the services, applies the test migrations and writes `env.txt`.
2. proc: each run builds its own pipeline, streams, and samples the processor once per second into `samples.tsv`. After the stream it waits until the processor merged everything (`drain_s`), records the peaks, flushes every window, waits for the sink (`sink_drain_s`), and compares total counts per spec with the SQL reference.
3. ch: per table, INSERT, wait for merges, read the sizes and the INSERT / merge costs from `system.parts`, `system.columns`, `system.query_log` and `system.part_log`, then the four queries with their costs from `system.query_log`.
4. I will quote medians of the 3 repeats per cell (proc level, ch variant x cardinality), and for queries the median of the medians of 10 runs.
5. Criteria for discarding a run, decided now:
   - status not `OK` (proc) or not `OK` in `ch_runs.tsv`.
   - proc: `events_per_s` more than 5 % below 5,000 (the producer was the limit).
   - proc: emit errors or dead letters, or side output with any reason other than `state_limit`.
   - proc: host CPU above about 70 % during a run below 1M: then lag would measure the host.
   - ch: `MERGES_RUNNING` (merges had not settled before the queries).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
