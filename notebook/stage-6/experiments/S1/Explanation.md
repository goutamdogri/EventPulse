# S1 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what really happens to Postgres when hundreds of clients connect to it directly, compared with the
same clients going through PgBouncer in transaction mode, and how big PgBouncer's pool should be. Stage 6 put
PgBouncer in front of every Postgres (S6-F3) and sharding multiplies the services and connections that reach the
databases, so "one connection per client" stops being an option at some point. Once I know where direct connections
start to hurt, and where the pool size stops helping, I can explain why EventPulse pools, and check the pool sizes I
picked in `pgbouncer.ini` (20 for the core database, 10 per shard) against data instead of a rule of thumb.

## Hypothesis

With hundreds of direct connections, Postgres spends a growing share of its time on things that are not
transactions: the kernel switching between hundreds of runnable backend processes on 2 CPUs, contention on the
shared structures every transaction touches (WAL insertion and flush, the proc array for snapshots), and private
memory for every backend. PgBouncer keeps the number of backends at the pool size, so Postgres works on a few
transactions at a time and the rest wait in PgBouncer's queue, which is cheap and fair (first come, first served).
So pooling should reach equal or better throughput with far fewer server connections, a much shorter latency tail
at high client counts, and far less memory, and there should be a pool size (a few per core) above which more
server connections only add contention.

## Predictions (written before the run)

Assumptions behind the numbers (none of them measured yet): a small ingest INSERT plus commit costs Postgres about
100-150 us of CPU, so 2 cores give a ceiling of about 2 / 125 us = 16,000 tps; a WAL flush costs about 0.2-2 ms and
group commit puts many commits into one flush once there are dozens of committers, so the flush is not the limit at
50+ clients; PgBouncer spends about 20-30 us of its single CPU per transaction, a ceiling of about 1 / 25 us = 40,000 tps.

1. **Low client count (50): no real difference.** Direct and PgBouncer (pool 20) within 15 % of each other in tps,
   both in the 8,000-16,000 tps range (CPU-bound on the 2-core quota). PgBouncer's CPU stays well under one core
   (about 10,000 tps x 25 us = 0.25 core). Average latency about 50 / 10,000 = 5 ms in both.
2. **Direct degrades at 1000, PgBouncer does not.** Direct at 1000 clients reaches at least 20 % less tps than direct at
   its best (50 or 200). PgBouncer at 1000 stays within 10 % of PgBouncer at 200. I would be surprised if direct lost
   less than 10 %, and would not be surprised by 40 %.
3. **Same average, different tail.** In a closed loop, average latency = clients / tps (Little's law), so at 1000 clients
   both modes have an average near 1000 / 10,000 = 100 ms. Behind PgBouncer almost all of it is spent in PgBouncer's
   queue (`cl_waiting` near 1000 - 20 = 980, `sv_active` = 20) and the queue is FIFO, so p99 / p50 stays below 2.
   Direct, the waiting is in the run queue and in lock waits, which are not in order, so p99 / p50 is 3 or more.
4. **Context switches.** Voluntary switches per transaction are similar in both modes (a few per transaction by nature:
   waiting for the next client message, waiting for the flush). Involuntary switches per transaction at 1000 clients
   are at least 10 times higher direct than behind PgBouncer (1000 runnable processes on 2 cores vs 20).
   The wait-event panel shows more `LWLock` waits (WALWrite, WALInsert, ProcArray) direct at 1000 than at 50.
5. **Memory.** Private (anon) memory of the Postgres container grows by roughly 1-3 MB per backend: direct 1000 is
   1-3 GB above PgBouncer 1000 (which has 20 backends), direct 50 is about 50-150 MB. Direct 1000 may come close to
   the 3 GB container limit.
6. **Connection time is not where PgBouncer wins.** Opening 1000 connections takes about 1-3 s in both modes:
   direct = 1000 forks plus 1000 SCRAM checks (~1-3 ms CPU each) spread over 2 cores; through PgBouncer = 1000 SCRAM
   checks on PgBouncer's single thread (1000 x ~2 ms = 2 s). I would be surprised if PgBouncer opened them 5 times faster.
7. **Pool-size sweep (1000 clients).** tps rises from pool 5 to a peak around pool 10-20 (about 2-5 backends per core:
   one on the CPU, the others waiting for the flush), is flat or slightly lower at 40, and at least 10 % below the peak
   at 100. Pool 5 is 10-30 % below the peak (too few committers to fill the CPUs while some wait on the flush).
8. **Churn (a new connection per transaction, 200 clients).** Direct collapses to about 2 cores / (2-5 ms per
   fork + SCRAM + exit) = 400-1,000 tps, with a system-CPU share above 40 % (fork, process teardown). Behind PgBouncer,
   Postgres' CPU per transaction is at least 5 times lower (server connections are reused), but the tps is limited by
   PgBouncer's single thread doing SCRAM for every new client: about 1 / 1-2 ms = 500-1,000 new connections/s. So the
   tps of the two modes is within a factor of 2 of each other; I do not know which one wins.
9. **What should not change.** No failed transactions or aborted clients in any run; the commits counted by Postgres
   match pgbench's tps; pgbench's CPUs stay under 70 % busy.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | `ep-pg-s1`: postgres:15, database `s1`, max_connections 1100, shared_buffers 128 MB, synchronous_commit on, cpuset 1,7,2,8 with a 2-cpu quota, 3 GB memory. `ep-pgbouncer-s1`: PgBouncer 1.26.1, transaction mode, pool 20 (5/10/40/100 in the sweep), reserve pool 0, max_client_conn 2000, cpuset 0,6 with a 1-cpu quota, nofile 8192. Both SCRAM. |
| Sysctls           | none changed; `kernel.sched_autogroup_enabled`, `net.core.somaxconn` recorded in env.txt. Soft open-files limit of the script raised to 8192 |
| Route / generator | pgbench 18 on the host, `taskset -c 3,9,4,10`, 4 threads, closed loop, `write.sql` (one INSERT per transaction), connects to the container IPs (no docker-proxy); 10 % of transactions logged for percentiles |
| Matrix            | matrix: {direct, pgbouncer} x {50, 200, 1000} clients; pool: pgbouncer 1000 clients x pool {5, 10, 40, 100}; churn: {direct, pgbouncer} x 200 clients with `-C`. 3 repeats, cases rotated per repeat, 60 s per run (churn 30 s), first 10 s dropped. 36 runs, about 48 min |
| Dashboard         | [S1 - Connection storm.json](../../../../infra/observability/dashboards/stage-6/S1%20-%20Connection%20storm.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Start only the monitoring containers and reload Prometheus; stop the runtime stack so nothing else runs on cpus
   1,7,2,8. `./run.sh` starts `ep-pg-s1`, `ep-pgbouncer-s1` and its exporter, creates the tables, starts the three
   textfile exporters, and records env.txt.
2. Every run: recreate PgBouncer with the run's pool size (also before direct runs, so PgBouncer holds no server
   connections), truncate `s1_events`, `CHECKPOINT`, wait 5 s, then pgbench for 60 s (churn 30 s). After the run,
   capture `SHOW POOLS`, read one number per signal from Prometheus for the steady window (from 10 s after all
   connections are open to the end), and append a row to summary.tsv with `analyze.py pgbench`.
3. All runs are measured runs; there are no probe runs (the samplers are cheap and run the same way in every run).
4. Headline numbers are the median of the 3 repeats per case, with the range.
5. A run is discarded (decided now): any failed transaction or aborted client (verdict COLLAPSED); pgbench's CPUs above
   70 % busy in the steady window; Postgres restarted or a backend was OOM-killed (processes drop to the background
   count mid-run); a disk-write burst inside the steady window that looks like a checkpoint; another container busy
   on cpus 1,7,2,8 (the preflight warning was printed and the other containers were running).
6. A case with fewer than 3 valid repeats is reported as such, and its numbers are not used for a verdict.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
