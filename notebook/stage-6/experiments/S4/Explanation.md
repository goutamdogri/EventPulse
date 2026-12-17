# S4 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 6 range-partitioned five growing tables by time (outbox daily, the others monthly) and replaced row-level
retention with dropping partitions (`services/partition-maint`). I want numbers for what that buys and what it
costs: which queries get faster, which get slower, how much the planner pays per partition, and how DELETE and DROP
compare for removing old data (time, WAL, disk, dead rows, vacuum, impact on readers). Then I can say for a new table
whether to partition it, by what and how finely, and how to write its queries so they prune.

## Hypothesis

Queries that constrain the partition key touch one partition and get faster in proportion to how much data they
skip; queries without the key (or with the key inside a function) plan and scan every partition and are slower than
on a plain table, because every partition has its own index to probe. Planning time, first-query time on a new
connection, backend memory and locks grow linearly with the number of partitions, so thousands of tiny partitions
cost more than they save. Removing a month by `DETACH` + `DROP` takes milliseconds, writes almost no WAL and gives the
disk back at once; deleting the same rows takes seconds, writes hundreds of MB of WAL, leaves the rows dead,
autovacuum does not come for it, and the following VACUUM takes tens of seconds and still does not shrink the table.

## Predictions (written before the run)

Common numbers: 20M rows per table (the PRD says 100M; the disk has room for about 8 GB). A row is about 72 bytes +
4 bytes of line pointer, about 107 rows per 8 KB page: heap about 1.5 GB, the two indexes about 1.2 GB, so about
2.8 GB per table and 5.6 GB for both. That is far more than shared_buffers (128 MB) and more than the container's
3 GB memory limit (page cache included), so a full scan of ev_flat reads from disk at least partly. A month is about
1.67M rows, 125 MB of heap.

1. **key_hour (tenant + one hour).** About 20M / 1000 tenants / 8760 hours ≈ 2.3 rows per call, an index scan on
   both. ev_part plans one partition, so planning is a little longer (bounds check: about 0.05 ms more) but the
   index is smaller. Latency within ±25% of each other, both well under 1 ms. Generic plan on ev_part: 1 partition
   left, `Subplans Removed: 12`.
2. **key_month (one whole month).** ev_part: one partition, a seq scan of 125 MB (1.67M rows); ev_flat: no index
   starts with `ts`, so a seq scan of all 1.5 GB (20M rows). About 12x the data: ev_part 80-200 ms, ev_flat 1-3 s,
   a ratio of 10-15x (less if both are cached, more if ev_flat comes from disk). This is the case partitioning is
   made for.
3. **by_id (no key).** ev_flat: one probe into a 4-level B-tree, about 4 buffers, about 0.05-0.1 ms. ev_part: 13
   probes (12 months + DEFAULT), about 13 x 3-4 buffers; latency 3-5x higher. 13 partitions scanned in both the custom
   and the generic plan, `Subplans Removed: 0`.
4. **tenant_latest (no key, ORDER BY ts DESC LIMIT 20).** ev_flat: one backward index scan, about 0.1 ms. ev_part:
   because of the DEFAULT partition the planner cannot use an ordered Append that stops after the newest month; it
   uses `Merge Append` and starts an index scan in all 13 partitions: 13 partitions scanned, latency 2-4x higher.
5. **func_day (date_trunc on the key).** No pruning on either: every row of both tables is read. Same amount of
   data, so latency within ±30% (both 1-4 s per call); 13 partitions scanned on ev_part.
6. **Planning time on ev_part** for queries without pruning (by_id, tenant_latest, func_day) about 2-5x that of
   ev_flat, but still well under 1 ms with 13 partitions: not what makes them slower at this count; the extra index
   probes are.
7. **many, pruned custom plan:** planning time about the same at 10 and 5000 partitions (the planner prunes before it
   opens partitions), about 0.1-0.3 ms.
8. **many, generic plan / unpruned query:** planning time grows linearly with the partition count: about 0.2 ms at
   10, about 2 ms at 100, about 20 ms at 1000, about 100 ms at 5000; at 1000 and above planning takes longer than
   executing. The unpruned query scans every partition (execution also grows linearly).
9. **many, new connection:** the first pruned query on a new connection costs about 1 ms at 10 partitions and grows
   with the count (the partition descriptor is loaded for all bounds): several ms at 1000, tens at 5000; the second
   query is back to normal. Backend memory after one unpruned query: about 2 MB at 10, about 20-25 MB at 1000, about
   100 MB at 5000. Locks held by an unpruned query: about 3 per partition (the partition and its 2 indexes): about
   30, 300, 3000, 15000.
10. **many, DDL:** creating the partitions and building indexes grows linearly: tens of ms at 10, seconds at 1000,
    tens of seconds at 5000. Dropping the table: a few ms at 10, about 0.3 s at 1000, 1-2 s at 5000.
11. **retention, delete (ev_flat).** 1.67M rows: 2-10 s. WAL: about 125 MB of full-page images (the month's pages are
    contiguous at the start of the heap, each touched for the first time after the CHECKPOINT) + about 55 bytes per
    row (90 MB), about 200 MB. Table size unchanged. 1.67M dead rows. Autovacuum threshold 50 + 0.2 x 20M ≈ 4M:
    autovacuum does not start within 60 s. VACUUM: reads the month's heap pages and both indexes in full (1.2 GB),
    10-40 s, 100-300 MB of WAL. Size after VACUUM: still unchanged (the free pages are at the start of the file, only
    trailing pages are truncated). Background reader p99 2-5x its normal value during the DELETE (cpu and disk
    contention under the 2-cpu quota).
12. **retention, drop (ev_part).** DETACH + DROP: 10-100 ms, under 1 MB of WAL, size down by about 1/12 (about 230 MB)
    at once, 0 dead rows, no autovacuum needed, VACUUM of ev_part afterwards under 1 s (all pages all-visible).
    Background reader max latency about the DETACH's duration (it waits for the ACCESS EXCLUSIVE lock), under 100 ms.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | `ep-pg-s1` (postgres:15, cpuset 1,7,2,8, quota 2 cpus, memory 3 GB incl. page cache, shared_buffers 128 MB, max_connections 1100, autovacuum defaults) |
| Tables            | ev_flat (plain) and ev_part (12 monthly partitions + DEFAULT), the same 20M rows, PRIMARY KEY (id, ts) and INDEX (tenant_id, ts) on both, VACUUM ANALYZE after loading; ev_many 2M rows in 10 / 100 / 1000 / 5000 partitions |
| Sysctls           | none |
| Route / generator | `driver.mjs` (Node 24, node-postgres 8) on cpus 3,9,4,10, directly to pg-s1, 2 connections; DDL, DELETE, DROP and VACUUM by psql from `run.sh` |
| Matrix            | query 10 runs (5 shapes x 2 tables, 15 s + EXPLAIN probes), many 4 runs, retention 2 runs; 3 repeats, variants rotated per repeat; all repeats of a part before the next part; 48 runs + setup, about 48 min |
| Dashboard         | [S4 - Partition pruning and retention.json](../../../../infra/observability/dashboards/stage-6/S4%20-%20Partition%20pruning%20and%20retention.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `./run.sh` starts pg-s1 and the exporters (container, tables, activity), records env.txt, builds both tables
   (load, then indexes, then VACUUM ANALYZE and CHECKPOINT) and writes setup.tsv.
2. query: per run one warm-up call outside the window, then 15 s of closed-loop calls with random values (2
   connections), then 5 EXPLAIN ANALYZE with the values and 5 of the generic plan; one row in summary-query.tsv
   (latency, planning and execution medians, partitions in the plan and scanned, Subplans Removed, buffers, pg-s1
   cpu seconds and disk reads from Prometheus).
3. many: build ev_many with N partitions (DDL, load, indexes, VACUUM ANALYZE timed), run the probes and a 10 s loop
   of the pruned query, measure its size, drop it (timed); one row in summary-many.tsv.
4. retention: CHECKPOINT, start the background reader, run the DELETE or the DETACH + DROP of month r (timed, WAL and
   size before and after, dead rows), stop the reader, watch 60 s for autovacuum, wait for any running vacuum, then
   VACUUM (timed, WAL, size after); one row in summary-retention.tsv.
5. A difference counts as observed if all 3 repeats agree on its direction; numbers are the median and range of the
   3 repeats.
6. Discard rules, decided now: a run with driver errors > 0; a query run whose table differed from its twin in row
   count (setup failed); a retention run whose background reader wrote no result (its latency columns only).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
