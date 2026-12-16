# W6 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know how small ClickHouse inserts can get before they hurt, and in which way they hurt: the sink falling behind, parts piling up, queries slowing down, or ClickHouse refusing inserts. The sink batches rows by size (`CH_BATCH_MAX_ROWS`, 10,000) and by time (`CH_FLUSH_INTERVAL_MS`, 1 s), and I chose those defaults without numbers. Both directions have a cost: smaller batches make the dashboard fresher but make more parts, bigger ones protect ClickHouse but make the data staler. With the numbers I can justify the defaults (or change them), say what freshness a given batch policy buys, and say when asynchronous inserts are the right tool and when they are not.

## Hypothesis

Inserting small batches at high frequency creates many parts, slows queries, and eventually refuses inserts.

The mechanism I think is behind it:

- **One part per insert.** Every synchronous INSERT writes a new part per partition it touches. Inserts per second = new parts per second.
- **Merges have a budget.** Background merges remove parts at a limited rate. If new parts arrive faster, the count per partition grows.
- **Queries open every part.** A query opens every active part, so a growing count makes queries slower.
- **ClickHouse pushes back.** Above `parts_to_delay_insert` ClickHouse delays inserts, and above `parts_to_throw_insert` it refuses them with `TOO_MANY_PARTS`.
- **The sink limits itself first.** The sink writes each Kafka partition sequentially (one batch after the other). With tiny batches it is limited by its own round trips before ClickHouse has to stop it. Concurrent tiny writers (the burst) have no such limit.
- **Async inserts.** They merge many small INSERTs into one part, but each INSERT waits for the buffer. They help many concurrent writers, not one sequential writer.

## Predictions (written before the run)

Numbers used below: sink runs offer 2,000 events/s for 120 s = 240,000 rows over 3 Kafka partitions, about 667 rows/s per partition, plus 30 s of tail. All rows fall into one day partition, so a synchronous insert makes one part. I assume a small synchronous INSERT round trip of **3 to 10 ms** on this machine, and the thresholds of recent ClickHouse versions, **`parts_to_delay_insert` = 1,000** and **`parts_to_throw_insert` = 3,000**. If `ch_settings.tsv` shows other values, the thresholds in predictions 6 and 7 move with them.

### Sink cells

1. **Rows per insert and inserts per second** (rows per insert = min(size limit, 667 x flush seconds)):

   | Cell | rows / insert | inserts / s (3 partitions) | bound by |
   |---|---|---|---|
   | `1@30000` | 1 | limited by round trips: **300 to 900** | the sink itself |
   | `100@30000` | 100 | 20 | size |
   | `1k@30000` | 1,000 | 2 | size |
   | `10k@30000` | 10,000 | 0.2 | size |
   | `100k@30000` | ≈ 20,000 | 0.1 | time |
   | `100k@100` | ≈ 67 | 30 | time |
   | `10k@1000` (default) | ≈ 667 | 3 | time |
   | `100k@5000` | ≈ 3,300 | 0.6 | time |
   | `1@1000a` | 1 | **15 to 60** (each INSERT waits 50 to 200 ms for the async buffer) | the async timeout |

2. **Does the sink keep up?** (`stored_pct` at the end)
   - Every cell except the two 1-row cells stores **100 %**. The tail of 30 s covers even the 30 s interval.
   - `1@30000`: 300 to 900 rows/s against 2,000 offered, so **20 to 60 % stored**. The lag rises in a straight line to **100,000 to 200,000** records by the end of the stream.
   - `1@1000a`: **1 to 4 % stored**, the slowest cell of all. One sequential writer per partition gains nothing from async inserts and pays a whole buffer timeout per row.

3. **Freshness** (`fresh_p50_s` / `fresh_p99_s`, bucket bounds):
   - `100@30000` and `100k@100`: well under 1 s.
   - `10k@1000`: p50 ≈ 0.5 to 1 s, p99 ≈ 1 to 2.5 s.
   - `1k@30000`: p50 ≈ 1 s, p99 ≈ 2.5 s (1,000 rows take 1.5 s to fill).
   - `100k@5000`: p50 ≈ 2.5 to 5 s, p99 ≈ 5 to 10 s.
   - `10k@30000`: p50 ≈ 10 s, p99 ≈ 25 s (15 s to fill a batch).
   - `100k@30000`: p50 ≈ 25 s, p99 ≈ 50 s (the 30 s cut).
   - The 1-row cells: unbounded. Their freshness grows with the lag, minutes by the end.

4. **Parts.**
   - **Created:** `parts_created` ≈ inserts. 1-row sync: **50,000 to 130,000**. `100k@100`: about 4,500. `10k@1000`: about 450. The size- and time-bound cells with big batches: 15 to 3,000.
   - **Active, 1-row sync:** merges of tiny parts are cheap, so I expect them to keep up with a few hundred parts per second. `max_active_parts` **between 50 and 400**, **below the delay threshold**: `delayed_inserts` = 0 and `too_many_parts` = 0.
   - **Active, batched cells:** **under 30**.
   - **Async:** creates far fewer parts than inserts (one per buffer flush): `parts_created` < inserts / 2.

5. **Merges.** `merges` and `merge_s` are highest in the 1-row sync cell (thousands of merges, tens of seconds of merge time) and near zero for the big batches, which leave a handful of parts.

6. **Probe query** (count per minute on the table):
   - Batched cells: p50 **3 to 15 ms**.
   - `1@30000`: **10 to 60 ms** with a few hundred parts, although the table has fewer rows than the others (the sink stored less).

### Burst cells (one row per INSERT, as fast as possible)

7. **Sync bursts:**
   - **1 client:** about **100 to 300 inserts/s**. Parts like the 1-row sink cell, no delays.
   - **8 clients:** **800 to 2,500 inserts/s**. Active parts climb into the hundreds, possibly near the delay threshold.
   - **32 clients:** **2,000 to 5,000 inserts/s** at first. The part count reaches `parts_to_delay_insert`, so **`delayed_inserts` > 0** and the insert p99 jumps to **hundreds of ms**. That throttles the clients to the merge rate.
   - **TOO_MANY_PARTS:** I expect **none, or only a few**, because the delay is designed to keep the count below the throw limit. This is the prediction I am least sure of. If merges are faster than I think, even 32 clients never reach 1,000 parts; if they are slower, the 32-client burst gets refusals.

8. **Async burst, 32 clients:**
   - Every INSERT waits for a buffer flush, so throughput is about 32 rows per flush x 5 to 20 flushes per second ≈ **150 to 650 inserts/s**. That is lower than 32 synchronous clients.
   - But it makes **about 100x fewer parts** (`parts_created` ≈ flushes, a few hundred in 60 s), with active parts **under 30** and no delays.

9. **Probe query in the bursts:** grows with active parts. **50 to 300 ms** in the 32-client sync burst at its peak, under 20 ms in the async burst.

### What I expect NOT to change

- Rows are never lost: `stored_rows` = rows the sink reports as inserted (no retries) in every sink cell.
- No sink retries except if ClickHouse refused inserts.
- In the batched cells, the probe query stays in the same few milliseconds whatever the batch size above about 1,000 rows.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | sink runs: `services/sink-clickhouse/dist/main.js` (role raw), spawned by the bench, on port 8032, writing into the run's own table. Both: the running `ep-clickhouse` container (4 CPUs, 6 GB unless `CH_CPUS` / `CH_MEM` say otherwise). Nothing CPU-pinned |
| Sink config       | per cell: `CH_BATCH_MAX_ROWS`, `CH_FLUSH_INTERVAL_MS`, `CH_ASYNC_INSERT`; defaults otherwise (`CH_MAX_BUFFERED_ROWS` = 4 x rows, `CONSUMER_PARTITIONS_CONCURRENTLY=6`, dedup token on) |
| Table             | `w6_<run>_<id>`, `CREATE TABLE ... AS events_raw` in `eventpulse_test` (ReplacingMergeTree, day partition, events_raw's sort key, no materialized views), dropped after the run |
| Sysctls           | none changed |
| Route / generator | no HTTP. sink: a paced Kafka producer, 2,000 events/s over 3 partitions for 120 s (+ 30 s tail). burst: 1 / 8 / 32 / 32-async clients, one row per INSERT, 60 s |
| Matrix            | per repeat 9 sink + 4 burst runs, 3 repeats = 39 runs, about 96 min |
| Dashboard         | [W6 - Tiny inserts and too many parts.json](../../../../infra/observability/dashboards/stage-4/W6%20-%20Tiny%20inserts%20and%20too%20many%20parts.json) |
| Versions          | filled in after the run from env.txt and ch_settings.tsv |

## Method (planned)

1. `run.sh` checks the containers, the port and the memory, builds the sink, applies the test migrations and writes `env.txt`; the bench writes ClickHouse's thresholds to `ch_settings.tsv`.
2. Each run creates its table, then either streams through the sink (120 s + 30 s) or runs the burst (60 s + 10 s), sampling parts, merges and the sink once per second and timing the probe query every 5 s.
3. After the run: the table's final parts and rows from `system.parts`, new parts and merges from `system.part_log`, delayed and refused inserts from `system.query_log`, the sink's histograms and counters from its `/metrics`. Then the table is dropped.
4. I will quote medians of the 3 repeats per cell.
5. Criteria for discarding a run, decided now:
   - status not `OK`.
   - sink runs: the producer offered more than 5 % fewer than 240,000 rows.
   - host CPU above about 70 % during a run, unless the run is a burst (bursts are meant to load ClickHouse): then insert times measure the host.
   - another heavy ClickHouse workload in the run's window (merges of other tables in `MaxPartCountForPartition` or `Merge` that the run's own table does not explain).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
