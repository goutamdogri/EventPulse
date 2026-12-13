# ADR 0036: Every realtime gateway instance reads everything

- **Status:** Accepted for Stage 9.
- **Date:** 2026-12-13
- **Author:** Goutam Dogri
- **Stage:** 9, step 8 (S9-F6)
- **Affects:** `services/realtime-gateway` ([`src/source/aggregates.ts`](../../services/realtime-gateway/src/source/aggregates.ts),
  [`src/source/alerts.ts`](../../services/realtime-gateway/src/source/alerts.ts)), the Envoy edge
  ([`deploy/envoy/envoy.yaml`](../../deploy/envoy/envoy.yaml)), [realtime protocol](../realtime-protocol.md) §10

## Context

With more than one gateway instance, each one must have the data of every tenant whose dashboards it serves. The data
comes from `aggregates.out` (all tenants, partitioned by tenant) and `alerts.changed`. Where a client lands is decided
by the edge (least request) at every connect and reconnect: after a drain, a crash or a scale-up a client moves to
another instance and must get a correct snapshot there at once.

## Options

| | Own reader per instance, full state (chosen) | A shared bus (Redis pub/sub or streams per tenant) | Tenant-sharded gateway pools |
| --- | --- | --- | --- |
| Data per instance | everything | only the tenants it serves, but it still needs a snapshot source (Redis state, or a query) | its shard's tenants |
| Broker egress | instances x topic rate | topic rate once (one relay), then Redis egress per instance | topic rate once over all pools |
| Memory per instance | the whole state | its tenants' | its shard's |
| Routing at the edge | any instance (least request) | any instance | by tenant: the edge must know the tenant before the upgrade (from the ticket), consistent hashing, rebalancing on pool changes |
| Moving parts | none new | a relay, a hot Redis on the update path, at-most-once pub/sub (gaps need a resync path), snapshot storage | a shard map, per-pool scaling, hot-tenant pools |
| Failure of one piece | one instance: its clients reconnect elsewhere | Redis down: every live dashboard stops | one pool: its tenants stop until it is back |

## Decision

- **Each instance consumes every partition of `aggregates.out` and `alerts.changed` itself** (no consumer group: a
  private assignment of all partitions, start replay from the warm-up horizon) and holds the whole state. Instances are
  interchangeable; the edge balances by least request and retries a draining refusal on another one.
- **Readiness waits for the warm-up**, and the edge only routes to ready instances, so a client never sees a half-built
  snapshot.
- Measured (`make realtime-fanout`, protocol §10): with 300,000 cells, one instance needs about 0.5 GB RSS (about
  750 bytes of heap per cell), warms up in 3.7 s from 33.5 MB, and reads about 210 KB/s at 1,800 records/s. Two and
  four instances double and quadruple the broker egress (75 MB and 168 MB at warm-up; 434 KB/s and 845 KB/s live) with
  the same memory each.

## Consequences

- Broker egress is `instances x topic rate`, and so is the cost of a start (each warm-up rereads the horizon). At the
  sizes above that is small: 4 instances at 1,800 records/s read under 1 MB/s.
- Adding instances adds connections, not state capacity: each one holds everything. The state, not the connections,
  bounds the instance size.
- Warm-ups started together compete (3.7 s alone, 6 s for four on one host): a rolling restart one at a time is the
  normal path; `up.sh` starts instances one after the other.

## When to revisit

- **State per instance above about 2 GB of heap** (around 2.5 million cells at the measured 750 bytes), or a warm-up
  above 30 s: shard tenants over gateway pools (the ticket already names the tenant, so the edge can route by it).
- **Broker egress of the gateway readers above about a quarter of the cluster's capacity**, or more than about 10
  instances: put one relay in front (a per-tenant stream) so the topic is read once.
- Experiment U-series runs (Stage 9 step 9 budget) re-measure with the processor's real output rate.
