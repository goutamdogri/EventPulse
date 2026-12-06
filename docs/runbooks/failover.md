# Runbook: core Postgres failover, replica lag, rebuilding the replica (S6-F2)

**The pair:** the core database (shard `s1`, global tables) runs on two nodes, containers `postgres` (:5434) and
`postgres-replica` (:5436). One is the primary, the other a hot standby streaming WAL through a physical slot
(`ep_postgres`, `ep_postgres_replica`). Which one is the primary is decided in ONE place: `pg-directory`, table
`core_primary` (`make psql-directory`, then `SELECT * FROM core_primary; SELECT * FROM core_primary_history`).

Services never address a node: they go through PgBouncer, whose core entries follow `/state/core-hosts`
(`eventpulse`, `eventpulse_session` -> the primary; `eventpulse_ro` -> the replica, or the primary when there is none).

```bash
make pg-failover-status        # marker, each node's role, lag, PgBouncer's core hosts
```

Realism: both nodes, PgBouncer and the directory share one machine. A failover here shows the mechanics and their
order, not production timings.

## When

| Signal | Section |
| --- | --- |
| Alert `ReplicaLagHigh` (`ep:pg_replica_lag_seconds` > 5 s for 2 min) | [Replica lag](#replica-lag) |
| Alert `ReplicaNotStreaming` | [Replica not streaming](#replica-not-streaming) |
| Alert `ReplicationSlotWalRetainedHigh` | [Slot WAL](#slot-wal) |
| Alert `ReplicationHeartbeatStale` | [Heartbeat](#heartbeat) |
| Alert `CoreSplitBrain` | [Split brain](#split-brain): act now |
| The primary is down / must go down (host maintenance, a broken disk) | [Promote](#promote-the-standby) |
| A fenced node (container up, Postgres not running, log says `FENCED`) | [Rebuild the replica](#rebuild-the-replica) |

Dashboard: Grafana *EventPulse Stage 6 - Core read replica and failover* (`infra/observability/dashboards/stage-6/replica.json`).

## Replica lag

What it means: tolerant reads see older data. The read routers (step 2b) stop sending tolerant reads to the replica
above `REPLICA_MAX_LAG_MS`, so users mostly see higher primary load, not stale data.

```sql
-- on the primary: bytes and time behind, per standby
SELECT application_name, state, pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS bytes_behind, write_lag, replay_lag
FROM pg_stat_replication;
-- on the replica: is replay paused? what is it waiting for?
SELECT pg_is_wal_replay_paused(), pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), now() - pg_last_xact_replay_timestamp();
SELECT pid, now() - xact_start AS running, state, left(query, 80) FROM pg_stat_activity WHERE state <> 'idle' ORDER BY 2 DESC;
```

- **Receive LSN far ahead of replay LSN:** replay is slow or blocked. A long query on the replica holds replay for up to
  `max_standby_streaming_delay` (30 s), then is cancelled (`ep_pg_replica_conflicts_*` rises). Paused replay
  (`pg_is_wal_replay_paused() = t`, a forgotten experiment): `SELECT pg_wal_replay_resume();`.
- **Receive LSN behind the primary:** the network or the replica's disk. A write burst on the primary drains by itself.
- Trade-off knob: `PG_HOT_STANDBY_FEEDBACK=on` (infra/compose) stops vacuum from removing rows replica queries need:
  fewer cancellations, more bloat on the primary.

## Replica not streaming

```bash
make pg-failover-status
docker logs --tail 50 ep-postgres-replica      # or ep-postgres, whichever is the standby
```

- Container down: `docker start ep-postgres-replica`. It starts as a standby by itself (its `standby.signal`).
- Log says `FENCED`: it is a returning old primary, see [Rebuild the replica](#rebuild-the-replica).
- Log says `requested WAL segment ... has already been removed`: its slot was invalidated (it was gone too long):
  rebuild it from a fresh base backup (below).
- Right after a promotion this alert is expected until `rebuild-replica` has run.

## Slot WAL

A slot keeps WAL until its standby has received it. A standby that is gone keeps WAL piling up on the primary, up to
`max_slot_wal_keep_size` (4 GB): then the slot is invalidated (the disk is protected) and that standby needs a rebuild.

```sql
SELECT slot_name, active, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;
```

Bring the standby back, or, if it is gone for good, drop its slot: `SELECT pg_drop_replication_slot('ep_postgres_replica');`
(node-entrypoint.sh creates it again when the standby next starts).

## Heartbeat

`replication_heartbeat` (one row, core database) is rewritten every second by admin-api (`HEARTBEAT_INTERVAL_MS`).
Stale on the primary = no admin-api is running. Lag computed from it is then meaningless (both nodes age together, so
`ReplicaLagHigh` stays quiet by design), and the read routers' probe sees growing staleness and sends tolerant reads to
the primary. Start admin-api. (Step 3b adds a second writer in partition-maint.)

## Promote the standby

Planned (maintenance) or unplanned (primary dead). One command:

```bash
make pg-failover-promote                 # = scripts/pg-failover.sh promote
scripts/pg-failover.sh promote --force   # when the standby is not streaming or more than MAX_LAG_BYTES (16 MiB) behind
```

What it does, in this order (the order is the point):

1. **PgBouncer holds the core clients**: `PAUSE eventpulse` (waits for running transactions, queues new ones up to
   `query_wait_timeout` = 10 s), `KILL eventpulse_session` (the relay's and rule engine's leader locks and LISTEN live on
   the old primary; they re-elect).
2. **Fence the old primary**: `docker stop` it. A clean stop also sends its last WAL to the standby: a planned
   switchover loses nothing. Stopping it BEFORE promoting means there is never a moment with two primaries.
3. Wait until the standby has replayed everything it received.
4. `pg_promote()` the standby (new timeline); create a fresh slot on it for the old primary.
5. **Record it** in `pg-directory` `core_primary` (epoch + 1, timeline, operator) and `core_primary_history`.
6. **Repoint PgBouncer** (`/state/core-hosts`, RELOAD) and `RESUME`: the held clients run on the new primary.

It prints the write outage and each phase. Measured in the step 2a test (one machine): about 1 s, during which
admin writes waited instead of failing (250 writes at 10/s across a failover: 250 × 200, worst 1.2 s).

**What can be lost:** in an unplanned failover (the primary crashed), commits it acknowledged but had not yet sent to
the standby. Replication is asynchronous. Check after the fact on the rewound old primary (below): `pg_rewind` prints
where the servers diverged; anything the old primary wrote after that point is gone from the new timeline. The outbox
makes that visible for config changes (consumers apply by version; a missing version is never applied).

After a promotion there is no replica until you [rebuild](#rebuild-the-replica) the old primary: tolerant reads go to
the primary, `ReplicaNotStreaming` fires.

### Fencing: why the old primary cannot come back by itself

Every core node starts through `infra/compose/postgres/node-entrypoint.sh`, which reads `core_primary`:

| This node is | Its data | It starts as |
| --- | --- | --- |
| the marked primary | no `standby.signal` | primary |
| the marked primary | `standby.signal` (promotion interrupted) | standby, until `promote` is run |
| not the marked primary | `standby.signal` | standby of the marked primary |
| not the marked primary | empty | base backup from the primary, then standby |
| not the marked primary | no `standby.signal` | **nothing: FENCED** (log line, Postgres not started) |

So `docker start ep-postgres` / `make infra-up` after a failover cannot create a second primary. If pg-directory is
unreachable at start, the node uses the last marker it saw (`$PGDATA/ep_node_state`): fencing is only as good as the
directory and that file. A production setup adds a real fence (STONITH: power off, or revoke the old primary's
storage / network) and a consensus store; here the directory plays that role.

## Rebuild the replica

Rejoin the fenced old primary as a standby of the new one:

```bash
make pg-failover-rebuild                 # = scripts/pg-failover.sh rebuild-replica
```

It stops the node, runs `pg_rewind` against the primary (`wal_log_hints=on` makes that possible without checksums),
writes the standby config, starts it (node-entrypoint: standby), waits until it streams, and points PgBouncer's
`<db>_ro` at it. `pg_rewind` reports where the servers diverged: that is where unreplicated commits (if any) were
discarded.

If `pg_rewind` fails (the WAL it needs is gone, the data is damaged), rebuild from a fresh base backup: stop the node,
empty its volume (`eventpulse-postgres-data` or `eventpulse-postgres-replica-data`, destructive: be sure it is the
fenced node, not the primary), start it: node-entrypoint sees an empty data directory and runs `pg_basebackup`.

## Failback

Promote the other node again, then rebuild: `make pg-failover-promote && make pg-failover-rebuild`. The full cycle and
back, with checks at each step, is `make pg-failover-drill`.

## Split brain

`CoreSplitBrain`: both nodes report `pg_is_in_recovery() = false`. Only possible if fencing was bypassed (someone
removed `standby.signal` by hand, or started Postgres outside the entrypoint).

1. `SELECT node FROM core_primary` in pg-directory: that node is the primary. Stop the OTHER one now:
   `docker stop ep-postgres` / `ep-postgres-replica`.
2. Make sure PgBouncer points at the marked primary (`make pg-failover-status`; `/state/core-hosts`).
3. Writes that went to the wrong node are not on the primary. Find them before rebuilding it (it will be rewound and
   they are discarded): compare `updated_at` / ids of tenant config, rules, outbox rows written since the divergence.
4. `make pg-failover-rebuild`.

## Production notes (not done here)

- A dedicated replication role instead of the superuser (`pg_hba.conf` already allows replication by password).
- Synchronous replication (`synchronous_standby_names`) for zero loss on failover, at the cost of write latency and of
  writes stopping when the standby is down.
- An automatic failover manager (Patroni, pg_auto_failover) with a consensus store and real fencing instead of the
  manual script and pg-directory.

## On Kubernetes (Stage 7, step 3a)

The same procedure runs in the k3d cluster (and the cloud clusters) through `scripts/k8s/pg-failover.sh`: the same
marker, node entrypoint and fencing, with `kubectl exec` instead of `docker exec`
([ADR 0028](../adr/0028-stateful-systems-on-kubernetes.md)).

| Compose | Kubernetes |
| --- | --- |
| `make pg-failover-status` | `make k8s-pg-failover` (`ARGS=status`) |
| `make pg-failover-promote` | `make k8s-pg-failover ARGS=promote` (`ARGS="promote --force"`) |
| `make pg-failover-rebuild` | `make k8s-pg-failover ARGS=rebuild-replica` |
| `make pg-failover-drill` | `make k8s-pg-failover-drill` |
| `docker stop ep-postgres` (fence) | the node's StatefulSet is scaled to 0 (a deleted pod would be restarted) |
| pg_rewind in a helper container | pg_rewind inside the fenced pod: it stays alive (sleep), not ready, volume mounted |
| `/state/core-hosts` + RELOAD | ConfigMap `pgbouncer-core-hosts` (kept by upgrades) + `/tmp/pgbouncer/core-hosts` and RELOAD in every PgBouncer pod |

- Logs: `kubectl --context k3d-eventpulse -n ep-data logs postgres-replica-0 -c postgres` (`FENCED` lines included).
- A pod restart is **not** a failover: Kubernetes restarts the primary on its own volume and it comes back as the
  primary (the marker still names it). Promote only when the primary cannot come back soon.

### Node drain (Kubernetes)

The core pair has one PodDisruptionBudget (`maxUnavailable: 1`): a drain never takes both nodes, but it will take the
primary if it is on the drained node, which is an unplanned outage of writes until the pod restarts elsewhere (locally
it cannot: its `local-path` volume is bound to that node). Before draining a node:

1. `kubectl --context k3d-eventpulse -n ep-data get pods -o wide | grep -E '^postgres'`: which node holds the primary
   (`make k8s-pg-failover` says which pod is the primary).
2. If it is the node to drain: `make k8s-pg-failover ARGS=promote` first (the standby becomes the primary, the old
   one is fenced at 0 replicas), then drain, then `make k8s-pg-failover ARGS=rebuild-replica` once the node is back.
3. Single-pod systems (shards, directory, ClickHouse, the ring nodes) have no PDB on purpose (`minAvailable: 1` on one
   pod blocks every drain forever): a drain restarts them, a short outage of that system; in the cloud their EBS
   volume moves with them within the zone.
