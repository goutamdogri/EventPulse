# Runbook: two core Postgres primaries (split brain) (S6-F2, S7-F9)

Alert: `CoreSplitBrain` (page): both core nodes (`postgres`, `postgres-replica`) report they are not in recovery,
i.e. both accept writes. The fencing of Stage 6 (node entrypoint + the pg-directory marker) should make this
impossible; this alert is the check that it did.

## Symptoms

- `count(ep_pg_replica_in_recovery{server=~"postgres(-replica)?:5432"} == 0) > 1`.
- Writes may land on either node depending on which one PgBouncer points at.

## Impact

Data diverges silently: writes to the node that is not `core_primary` will be lost when it is rewound. Every minute
it lasts adds rows that need manual reconciliation.

## Likely causes

1. A returning old primary started without the node entrypoint (fencing bypassed: a manual `postgres` start, an image
   without the entrypoint).
2. pg-directory unreachable at the node's start, and its last remembered marker named itself.
3. A promotion done by hand (`pg_promote`) without updating the marker.

## Diagnosis steps

1. The marker: `scripts/pg-failover.sh status` (compose) / `make k8s-pg-failover` (k8s): which node is `core_primary`.
2. Which one PgBouncer writes to: the status output's "PgBouncer core hosts".
3. When each became primary: `pg_control_checkpoint()` timeline on each node, and their logs.

## Mitigation

1. Stop the node that is NOT the marked primary, now: compose `docker stop ep-postgres-replica` (or `ep-postgres`);
   k8s `kubectl --context k3d-eventpulse -n ep-data scale sts <node> --replicas=0`.
2. Make sure PgBouncer points at the marked primary (status; repoint if not).
3. Rejoin the stopped node as a standby: `rebuild-replica` (pg_rewind discards its divergent writes: export them first
   if they matter, e.g. `pg_dump` of the affected tables from the stopped node's volume).

## Escalation

The service owner, at once: divergent writes are a data incident and need a postmortem.

## Verification

Exactly one node not in recovery; the other streaming from it; `CoreSplitBrain` resolved.

## Related

[failover](failover.md) (Fencing, Split brain), [pg-primary-down](pg-primary-down.md).
