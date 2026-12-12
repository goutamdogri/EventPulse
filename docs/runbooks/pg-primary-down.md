# Runbook: the core Postgres primary is down (S7-F9)

Alert: `PostgresCoreDown` (page, `cause=data-plane`): admin-api's replication heartbeat writes to the core primary
through PgBouncer all fail (`ep_pg_heartbeat_writes_total{result="ok"}` flat while attempts continue). It inhibits the
SLO burn-rate pages it causes.

## Symptoms

- admin-api writes fail (tenant config, rules, API keys); the outbox stops growing; rule-engine and notifier cannot
  record transitions and deliveries; `ep_pg_heartbeat_writes_total{result="error"}` increasing.

## Impact

No configuration changes, no new alerts recorded or delivered. Event ingest continues (it does not write to Postgres
on the hot path) unless `AUTH_SOURCE=postgres` lookups miss their cache.

## Likely causes

1. The primary process / pod down (OOM, node lost, disk full).
2. PgBouncer down or pointing at the wrong node after an incomplete failover.
3. The primary fenced by mistake (a node started as FENCED: the marker in pg-directory names the other node).

## Diagnosis steps

1. Which node is marked primary and in what state: `scripts/pg-failover.sh status` (compose) /
   `make k8s-pg-failover` (k8s): marker, each node's role and lag, PgBouncer's core hosts.
2. The node's log: compose `docker logs --tail 50 ep-postgres`; k8s `kubectl --context k3d-eventpulse -n ep-data logs postgres-0 -c postgres` (look for FENCED).
3. PgBouncer: `make pgbouncer-pools` (compose) or `kubectl -n ep-data get pods -l app.kubernetes.io/name=pgbouncer`.

## Mitigation

- The primary restarts quickly (a pod restart on its own volume): wait for it; it comes back as the primary.
- It will not come back soon: promote the standby ([failover](failover.md): `make pg-failover-promote` /
  `make k8s-pg-failover ARGS=promote`); writes resume in seconds; rebuild the old primary later.
- PgBouncer wrong: repoint it (the failover script's `pgbouncer_point`, or restart PgBouncer: it reads the core hosts).

## Escalation

On-call engineer; the service owner before a forced promotion (`--force` accepts losing WAL the standby did not get).

## Verification

`ep_pg_heartbeat_writes_total{result="ok"}` increasing; admin-api writes work; `make k8s-data-health` (replica streaming again after the rebuild).

## Related

[failover](failover.md), [core-split-brain](core-split-brain.md), [ADR 0028](../adr/0028-stateful-systems-on-kubernetes.md).
