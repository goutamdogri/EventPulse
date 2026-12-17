# S3 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 6 added a hot standby to the core database, sends tolerant reads to it, and has a fenced failover script. I
want to see with numbers what that replica actually costs and protects: how far behind it falls when the primary is
busy, what happens to a long query on it, how often a client that reads its own write from the replica gets old
data, and what a failover does to writers (how long they cannot write, whether acknowledged writes get lost, whether
the old primary stays out). With these numbers I can say which reads may go to the replica, whether 3 s is a sensible
`REPLICA_MAX_LAG_MS`, which `hot_standby_feedback` / `max_standby_streaming_delay` setting suits EventPulse, and what
"asynchronous replication" means for data loss in a crash.

## Hypothesis

The replica falls behind when the primary writes heavily, because one replay process applies what many backends
produced, on the same cpus and disk; it catches up within seconds after the burst. A long query on the replica
conflicts with replaying VACUUM: with `hot_standby_feedback=off` replay waits up to `max_standby_streaming_delay`,
the whole replica falls behind by that much, and then the query is cancelled; with feedback on the query survives
and the dead rows stay on the primary instead. Reading your own write from the replica is often stale right after
the write and almost never after a few milliseconds when idle, but often stale under load; the default (primary)
admin read is never stale. A planned failover is about a second of held writes with no errors and no loss; a crash
adds the detection time, fails the writes in flight, and can lose acknowledged writes (the lag at the moment of the
crash). The old primary refuses to start (fenced) and needs `pg_rewind` to rejoin.

## Predictions (written before the run)

Common numbers. `burst.sql` inserts 50 rows of about 1 KB plus two index entries each: about 50 x (1.05 KB heap +
2 x ~40 B index + ~50 B record headers) ≈ 60 KB of WAL per transaction, more right after a checkpoint (full-page
images). The primary has a cpu quota of 2 and shares cpus 1,7,2,8 with the standby.

1. **lag, c2.** About 300-500 transactions/s, so 18-30 MB/s of WAL. One replay process handles that: peak lag under
   2 MB, `replay_lag` under 0.1 s, the heartbeat lag stays under 0.5 s, drains in under 1 s after the burst.
2. **lag, c8.** About 800-1200 transactions/s (40 000-60 000 rows/s), 50-70 MB/s of WAL. Near what replay can do
   while it shares cpus with the primary: lag in the order of 10 MB, `replay_lag` 0.1-1 s, drains within 1-3 s.
3. **lag, c32.** The primary is capped by its 2 cpus, so not much more throughput than c8 (maybe +20%), but the
   standby gets less cpu: lag keeps growing during the 45 s, to 100 MB or more, heartbeat lag several seconds (above
   3 s the admin-api router sends tolerant reads to the primary: `reason="lag"` > 0), and it takes as many seconds to
   drain as replay needs for the backlog (100 MB at about 60 MB/s ≈ 2 s once the burst stops; with less, I am wrong
   about the bottleneck). Which of c8 / c32 crosses the line where lag grows without limit is the main thing I want
   to read from this part; my guess is c32.
4. **conflict, fb-off-d30 (default).** The UPDATE + VACUUM at about 3 s produce a cleanup record that conflicts with
   the replica's 40 s snapshot. Replay stops; the heartbeat lag climbs about 1 s per second up to about 30 s; then
   the query is cancelled (`conflict with recovery`, 40001) about 30 s after the VACUUM, so about 33 s into a 40 s
   query; `snapshot_conflicts` +1; after the cancel the replica catches up in a second or two. VACUUM on the primary
   removes all 50 000 dead rows.
5. **conflict, fb-off-d5.** The same, but the cancel comes about 5 s after the VACUUM and the lag peaks near 5 s.
6. **conflict, fb-on-d30.** The query completes (about 40 s), no conflict, lag stays under 1 s. VACUUM VERBOSE
   reports about 50 000 rows "dead but not yet removable"; `n_dead_tup` stays about 50 000 until the query ends.
7. **ryw raw, idle.** One insert reaches the replica in about 1 ms (network on one host, flush, replay). The read
   right after the acknowledgement (d0) arrives at the replica a few hundred µs later: stale in roughly 20-70% of
   pairs, visible after a median of about 1 ms. d5, d20, d100: 0 stale (maybe a handful at d5).
8. **ryw raw, burst (8 background clients).** The replica is 0.1-1 s behind (prediction 2): d0, d5 and d20 close to
   100% stale, d100 still mostly stale; time to visible about the replay lag.
9. **ryw api.** `strong`: 0% stale, `X-EP-Read-Source: primary` on every read, idle and burst. `eventual`, idle: every
   read from the replica, a few % stale (the PUT response and the next GET take a few ms, most of the time the
   replica has caught up). `eventual`, burst: most replica reads stale; if the observed lag passes 3 s some reads go
   to the primary instead and are fresh.
10. **failover, graceful.** No errors at all: PgBouncer holds clients (PAUSE) during the switch. One latency spike
    of about the script's outage, 0.7-1.4 s (as in the Stage 6 drill). During the hold all 16 writer connections
    wait, so about 200 x 1 s - 16 ≈ 180 slots are skipped. Lost acknowledged writes: 0 (clean shutdown sends all WAL).
    The old primary logs FENCED and does not answer; `pg_rewind` has nothing or almost nothing to copy.
11. **failover, crash.** The inserts in flight at the kill fail (connection errors through PgBouncer); new ones wait
    in PgBouncer for a server connection or fail, for about 3 s (my fixed detection delay) + about 1 s of promote,
    so an outage of about 4-5 s and a few hundred skipped or failed inserts. Lost acknowledged writes: at 200 single
    row inserts per second the lag is about 1 ms, so 0-2 lost, most likely 0. The point is not the number but that
    it is not guaranteed 0. The rebuild goes through crash recovery first ("not shut down cleanly"), then `pg_rewind`
    reports where the histories diverged. FENCED as in 10.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | the dev stack's core pair: `ep-postgres` primary, `ep-postgres-replica` hot standby (postgres:15, asynchronous streaming, physical slots, cpuset 1,7,2,8 shared, quota 2 each, wal_keep_size 512 MB, max_slot_wal_keep_size 4 GB); PgBouncer `eventpulse` / `eventpulse_ro`; admin-api writes the heartbeat every second |
| Knobs             | conflict part: replica recreated with hot_standby_feedback off/on and max_standby_streaming_delay 30 s/5 s, put back to off/30 s at the end; REPLICA_MAX_LAG_MS 3000 (unchanged) |
| Sysctls           | none |
| Route / generator | pgbench 18 (`burst.sql`) and `driver.mjs` (Node 24, node-postgres 8) on cpus 3,9,4,10 via PgBouncer's container IP; the long replica query and the VACUUM by `docker exec psql`; failovers by `scripts/pg-failover.sh` |
| Matrix            | lag 3 variants (75 s), conflict 3 (about 50 s), ryw 12 (20 s), failover 2 (60 s + rebuild + failback); 3 repeats, variants rotated per repeat; 60 runs, about 66 min |
| Dashboard         | [S3 - Replica lag and failover.json](../../../../infra/observability/dashboards/stage-6/S3%20-%20Replica%20lag%20and%20failover.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `make up`, check `make pg-failover-status`. `./run.sh` checks the pair is healthy (marker on postgres, replica
   streaming), admin-api answers, records env.txt, creates `s3_burst` / `s3_probe`, and finds a tenant on shard s1.
2. lag: empty the table, CHECKPOINT, wait for 0 bytes of lag; sample `pg_stat_replication` every 0.5 s; burst 45 s;
   drain 30 s. Peak bytes, peak `replay_lag`, drain time (until under 1 MB), WAL MB/s from the LSN difference; the
   heartbeat lag and the router's lag fallbacks from Prometheus.
3. conflict: set the replica knobs (recreate only if they change), seed 200 000 rows, VACUUM, wait for 0 lag; start
   the 40 s REPEATABLE READ query on the replica; 3 s later UPDATE a quarter of the rows and VACUUM VERBOSE on the
   primary. Record the query's outcome and duration, the time from VACUUM to cancel, the snapshot conflict counter,
   the peak lag, removed / not removable rows.
4. ryw: empty `s3_probe`, wait for 0 lag, optionally start the background burst (3 s head start), run the driver
   20 s. Stale share, time until visible (raw), read source (api).
5. failover: start the writer (200/s, 60 s); at 15 s either promote, or kill and promote 3 s later. The writer
   reports acknowledged / failed / skipped inserts, the longest gap between acknowledgements (the outage), latency,
   and asks the new primary which acknowledged ids are missing. Then start the old primary (FENCED check), rebuild it
   with pg_rewind, fail back and rebuild again; the next run starts only from a healthy pair.
6. A behaviour is "observed" if all 3 repeats show it; numbers are reported as the median and range of 3 repeats.
7. Discard rules, decided now: a run where the standby was not streaming at the start (outside the failover part);
   a run where the heartbeat writer stopped (primary heartbeat age over 5 s) for the seconds columns only; a ryw or
   failover run whose driver wrote no result or had `skipped` > 0 outside the failover switch; a lag run where
   pgbench failed.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
