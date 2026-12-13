# Runbook: partition maintenance (S6-F1)

**What it is:** `services/partition-maint` (:8110) keeps the time partitions of the growing tables (step 3a,
[ADR 0022](../adr/0022-partitioning-keys-and-dedup.md)) on the core database and every shard. Every
`PARTITION_MAINT_INTERVAL_MS` (10 min) and at start, per table:

1. moves rows out of the `DEFAULT` partition into a partition of their own (a period that had no partition when they
   arrived);
2. creates the partitions ahead (outbox 7 days, monthly tables 3 months);
3. drops expired partitions (outbox 7 days, `webhook_security_audit` 90, `dlq_meta` 90 (365 with unreplayed dead
   letters), `action_log` 183, `alert_transitions` 395), after a safety check;
4. writes the replication heartbeat on the core primary (with admin-api, step 2a).

Writes never fail for lack of a partition: the `DEFAULT` partition takes them. What suffers when the job is down is
pruning, retention (the outbox grows: its row-level DELETE is off since step 3b) and, eventually, coverage.

```bash
make partition-maint-run            # a pass now, with its report (per database, per table)
curl -s localhost:8110/debug/stats  # specs, the last report, heartbeat
```

Dashboard: Grafana *EventPulse Stage 6 - Time partitions* (`infra/observability/dashboards/stage-6/partitions.json`).

## Job down

Alert `PartitionMaintDown` (or `PartitionMaintStale` when it runs but every pass fails).

- `make up` starts it when `services/partition-maint/.env` exists (copy `.env.example`); or
  `cd services/partition-maint && node --env-file=.env dist/main.js`.
- It holds no state: start it and the first pass catches up (creates what is missing, moves DEFAULT rows, drops what
  expired meanwhile).
- Several instances are safe: each DDL transaction takes `pg_try_advisory_xact_lock(hashtext('ep-partition-maint:<table>'))`
  and the loser skips the table (`ep_partition_ops_total{result="locked"}`).

## Stale

`PartitionMaintStale`: passes run but end with errors. `/debug/stats` -> `last[].tables[].errors`:

| Error | Meaning | Action |
| --- | --- | --- |
| `canceling statement due to lock timeout` | a long transaction holds the table; the DDL gave up after `PARTITION_MAINT_LOCK_TIMEOUT_MS` (2 s) and the rest of the table's DDL waits for the next pass (`skipped` reason `lock_timeout`) | find it: `SELECT pid, now() - xact_start, state, left(query, 80) FROM pg_stat_activity WHERE xact_start < now() - interval '1 minute';` end it or wait |
| `no such table` | a database without the step 3a migration | `make migrate-shards` (and `make migrate` for core) |
| `no DEFAULT partition` | someone detached or dropped it | `CREATE TABLE <t>_default PARTITION OF <t> DEFAULT;` |
| `updated partition constraint for default partition would be violated` | rows in DEFAULT for a period being created | the DEFAULT repair runs first and should have moved them; check its errors |

## Coverage low

`PartitionCoverageLow` (< 2 days of partitions ahead). The job is down or every create fails (see above). Nothing
breaks immediately (rows go to DEFAULT), but every row in DEFAULT is a row the repair must move later.

Create by hand if needed (idempotent, same names and bounds as the job):

```sql
SELECT ep_ensure_partitions('outbox', 'day', now(), now() + interval '7 days');
SELECT ep_ensure_partitions('action_log', 'month', now(), now() + interval '3 months');
```

## DEFAULT has rows

`PartitionDefaultHasRows` (30 min). The repair failed several passes in a row. It runs in ONE transaction per period
(detach DEFAULT, create the partition, move the rows, re-attach): a failure rolls it all back, no row is lost. Check
`last[].tables[].errors`; most often a lock timeout. To do it by hand, the same steps in one transaction with
`SET LOCAL lock_timeout = '2s'`:

```sql
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE action_log DETACH PARTITION action_log_default;
CREATE TABLE action_log_p202701 PARTITION OF action_log FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');
INSERT INTO action_log SELECT * FROM action_log_default WHERE window_start >= '2027-01-01' AND window_start < '2027-02-01';
DELETE FROM action_log_default WHERE window_start >= '2027-01-01' AND window_start < '2027-02-01';
ALTER TABLE action_log ATTACH PARTITION action_log_default DEFAULT;
COMMIT;
```

## Retention blocked

`PartitionRetentionBlocked` (info): expired partitions kept because

- **outbox `unpublished_rows`:** the partition still has rows the relay has not published. The relay is down or stuck:
  [outbox-stuck.md](outbox-stuck.md). Dropping it would lose `config.changed` events; the job never does.
- **dlq_meta `unreplayed_dead_letters`:** dead letters not replayed yet. Triage them
  ([dlq-triage-and-replay.md](dlq-triage-and-replay.md)); at 365 days they are dropped anyway (the Kafka DLQ topic keeps
  the records themselves for its own retention; `tools/dlq-replay reindex` rebuilds index rows from it).

## Leftover detached tables

A pass that died between `DETACH` and `DROP` leaves a table named like a partition but not attached
(`<t>_p202601`). The next pass drops it once expired (`skipped` reason `detached_not_expired` otherwise: someone
detached a recent partition by hand; re-attach it with `ALTER TABLE <t> ATTACH PARTITION <name> FOR VALUES ...`, which
also clears `detached_table_in_the_way` for its period).

## Too many partitions

`PartitionCountHigh` (> 500 on one table). Planning time and memory grow with the partition count. Either retention is
not dropping (see above) or a spec is too fine (`PARTITION_MAINT_SPECS`): days for a table that should be monthly.

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| make partition-maint-run | `kubectl --context k3d-eventpulse -n ep-app port-forward deploy/partition-maint 8110` then `curl -XPOST localhost:8110/debug/run` |
| make migrate / migrate-shards | the `ep-jobs` hooks run them on every `helmfile apply` (`make k8s-up`) |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
