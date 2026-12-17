# S3 Learnings: replicas, lag and failover

A read replica is a second Postgres that replays the primary's write-ahead log (WAL). Every change on the primary is
first written to the WAL; the primary streams that WAL to the standby, and the standby applies it, record by record,
to its own copy of the data. Readers on the standby see the data as of the last record it replayed. With
asynchronous replication (the EventPulse default: no `synchronous_standby_names`) the primary does not wait for the
standby: a commit returns to the client as soon as the WAL is flushed on the primary's own disk.

The path of one write, step by step:

1. A client commits on the primary. The WAL record is flushed locally and the commit returns: the write is
   **acknowledged**.
2. The walsender process sends the record to the standby's walreceiver, which writes it to the standby's disk
   (`write_lag`, `flush_lag` in `pg_stat_replication`).
3. The standby's startup process replays it (`replay_lag`). Only now can a query on the standby see the row.
4. Between 1 and 3 the replica is behind: a read there returns the old data (a **stale read**).

Three things follow from this, and S3 tries each:

- If the primary produces WAL faster than the one replay process can apply it, the gap between 1 and 3 grows.
- Replay and long queries on the standby can get in each other's way (a **recovery conflict**).
- If the primary dies between 1 and 2, the acknowledged write exists only on the dead primary. After the standby is
  promoted it is gone from the new history.

See also: [S1 Learnings](../S1/Learnings.md), [S2 Learnings](../S2/Learnings.md), `docs/runbooks/failover.md`,
`scripts/pg-failover.sh`, `packages/pg/src/router.ts` (the read router). Hypothesis and predictions:
[Explanation.md](Explanation.md).

## Concepts

**WAL and LSN.** The WAL is one long append-only byte stream. A position in it is an LSN (log sequence number, e.g.
`0/3A1F2B8`). `pg_current_wal_lsn()` on the primary is the end of the stream; `replay_lsn` is how far the standby
applied it. `pg_wal_lsn_diff(a, b)` is the distance in bytes. **Lag in bytes** = how much WAL is waiting to be
replayed. It says nothing about time by itself: 16 MB is one second of a heavy burst or an hour of an idle system.

**Lag in seconds.** What a reader actually feels: "the replica shows the world as it was N seconds ago". It is hard
to measure when the primary is idle (no new commits means nothing to compare). Two ways:
- `replay_lag` in `pg_stat_replication`: the time between a commit's WAL being flushed on the primary and the
  standby reporting it replayed. It goes to 0 (NULL) when nothing happens.
- A **heartbeat**: a row on the primary updated every second (`replication_heartbeat`, written by admin-api). On the
  replica, `now() - ts` of that row is the staleness, at most one heartbeat interval too high. EventPulse's
  recording rule `ep:pg_replica_lag_seconds` subtracts the primary's own heartbeat age, so a stopped writer does not
  look like lag.

**One replay process.** On the primary many backends produce WAL in parallel on several cpus. On the standby one
startup process applies all of it, one record after another. Replay is cheaper per record than the original work
(no parsing, no planning, no locking against other writers), so normally it keeps up. But a burst with many
writers and much WAL per transaction (big rows, several indexes) can produce more WAL per second than one process
can replay, especially when the standby shares its cpus and disk with the primary, like here.

**Hot standby and recovery conflicts.** A hot standby accepts read-only queries while it replays. Replay sometimes
has to do something a running query cannot live with:
- *snapshot conflict*: VACUUM on the primary removed dead row versions; replaying that removal would take away rows
  an older snapshot on the standby still has to see;
- *lock conflict*: the primary took an `ACCESS EXCLUSIVE` lock (DROP, TRUNCATE, some ALTERs) that replay must take
  too, while a standby query holds a lock on that table;
- *buffer pin*: replay needs to clean a page a query is reading.

Replay then waits for at most `max_standby_streaming_delay` (default 30 s). After that, the standby cancels the query
with `ERROR: canceling statement due to conflict with recovery` (SQLSTATE 40001). While replay waits, **all** replay
stops, so the replica falls behind for everyone. The counters are in `pg_stat_database_conflicts` on the standby.

**`hot_standby_feedback`.** With it on, the standby tells the primary the oldest transaction it still needs
(`xmin`). The primary's VACUUM then keeps the row versions that snapshot can see: no snapshot conflicts, but dead
rows pile up on the primary (bloat), as if the long query ran on the primary itself. It moves the cost, it does not
remove it.

**Read your own writes.** A client that writes and then reads back expects to see its own write. With reads sent to
a replica it may not, for as long as the replica is behind. Ways around it: read from the primary after a write (the
EventPulse default for admin reads: class `primary`; tolerant reads only with `?consistency=eventual`), wait until
the replica has replayed the write's LSN, or keep reads that must be fresh on the primary. `X-EP-Read-Source` tells
which node answered.

**Read routing on lag.** `packages/pg` probes the replica's heartbeat every `LAG_PROBE_MS`. A tolerant read goes to
the replica only while the observed lag is under `REPLICA_MAX_LAG_MS` (3000 ms); else it goes to the primary
(`ep_pg_read_route_total{target="primary",reason="lag"}`). That bounds staleness at about 3 s, not at 0.

**Failover.** When the primary is gone, the standby is told to become a primary (`pg_promote()`). It finishes
replaying what it received, starts a new **timeline** (a new history branch numbered in the WAL file names) and
accepts writes. Clients must then be pointed at it; here PgBouncer is repointed (`/state/core-hosts`, RELOAD) while
`PAUSE` holds the clients, so a planned switch looks like one slow query instead of errors.

**Planned vs unplanned.** In a planned switch the old primary is stopped cleanly first: a clean shutdown sends all
remaining WAL to the standby before it exits, so nothing acknowledged is lost. In a crash (`docker kill`, power
loss) the WAL that was flushed and acknowledged on the primary but not yet sent is lost with the switch. That is the
price of asynchronous replication: the loss window is the replication lag at the moment of the crash.

**Fencing and split brain.** If the old primary comes back and still thinks it is the primary, two nodes accept
writes: split brain, two diverging histories. EventPulse fences it: the node entrypoint checks the `core_primary`
marker in pg-directory, sees another node is primary and refuses to start (`FENCED` in its log).

**Divergence and `pg_rewind`.** A crashed old primary may have WAL that the new primary never got (the lost writes
above). Its history branched off before the new timeline. It cannot simply follow the new primary. `pg_rewind`
finds the point where the histories diverged, copies back the blocks that changed after it from the new primary, and
the node can then rejoin as a standby. The lost transactions are thrown away for good.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| `ep:pg_replica_lag_bytes` | a few KB, back to 0 within a second | grows during writes and does not drain = replay cannot keep up |
| `ep:pg_replica_lag_seconds` | under about 1 s | grows steadily while writes are low = replay is waiting (a conflict) or the standby is disconnected |
| `write_lag` small, `replay_lag` large | | WAL arrives, replay is the bottleneck or blocked |
| `ep_pg_replica_conflicts_snapshot` increasing | 0 | replica queries are cancelled by VACUUM replay |
| `pg_stat_user_tables_n_dead_tup` on the primary keeps growing | VACUUM brings it down | a standby with `hot_standby_feedback=on` holds an old snapshot |
| `ep_pg_read_route_total{reason="lag"}` | 0 | tolerant reads fall back to the primary: the replica is more than 3 s behind |
| `X-EP-Read-Source: replica` after a write | | the read may be stale |
| `ep_pg_replica_in_recovery` | exactly one node at 0 | two at 0 = split brain (`CoreSplitBrain`) |
| `pg_replication_slots_pg_wal_lsn_diff` | small | grows while a standby is down; the primary keeps that WAL (limit 4 GB here) |
| `FENCED` in the old primary's log after a failover | present | absent and the node answers queries = fencing failed |
| `pg_rewind` "servers diverged at WAL location" | | the old primary had WAL the new one does not have |

## Pitfalls

- **Reading lag in bytes as time.** 50 MB of lag can be gone in half a second after a burst. Look at both.
- **A heartbeat that stopped.** If admin-api is down, the replica's heartbeat age grows on both nodes; the raw
  replica age alone would look like lag. Always check the primary's heartbeat age next to it.
- **`replay_lag` is NULL or 0 when idle.** No commits means nothing to measure; that is not "0 s behind".
- **Measuring through the same cpus.** Primary, standby, pgbench and the other databases share cpus here. Lag caused
  by cpu contention is real on this machine but would be smaller with the standby on its own machine.
- **Long replica queries through PgBouncer.** PgBouncer's `query_timeout` (30 s) would cancel them first and hide
  the recovery conflict. S3's long query goes to the replica directly.
- **`hot_standby_feedback` as a fix.** It avoids cancellations by moving the problem to the primary (bloat, and
  VACUUM cannot remove rows a forgotten replica transaction holds).
- **Testing read-your-writes only on an idle system.** With no other writes the replica is milliseconds behind, and
  the bug hides until the first busy day.
- **"No errors" during a failover is not "no loss".** A writer can see every insert succeed and still lose the last
  ones acknowledged by a crashed primary. Only comparing acknowledged ids with the new primary shows it.
- **Promoting before replay finished.** Promoting while the standby still has received but unreplayed WAL is fine
  (promote replays it first); promoting a standby that is far behind on purpose (`--force`) throws away what it never
  received.
- **Forgetting the failback.** After a failover the cluster runs without a standby until the old primary is rebuilt;
  a second failure then has nowhere to go.
