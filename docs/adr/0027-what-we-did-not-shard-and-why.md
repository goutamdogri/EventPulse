# ADR 0027: What we did not shard, and why

- **Status:** Accepted for Stage 6.
- **Date:** 2026-12-05
- **Author:** Goutam Dogri
- **Stage:** 6, close-out (step 10)
- **Affects:** the scope of every Stage 6 mechanism; [sharding strategy](../sharding-strategy.md),
  [delivery guarantees](../delivery-guarantees.md) G26 to G33

## Context

EventPulse's Postgres holds metadata: tenants, their config, limits, keys, rules, endpoints, alerts and actions. It is
small (megabytes per tenant even for the largest seeded ones), and the heavy data, the events, already lives in Kafka
and ClickHouse. Nothing measured in Stages 1 to 5 showed a single Postgres running out of room or write throughput for
this data. The PRD says so plainly: Stage 6 shards Postgres to learn the mechanisms and measure their costs, not
because the system needs it today, and over-engineering without a measured need is itself a failure.

So two questions need an honest written answer: what Stage 6 deliberately left unsharded, and for what is sharded,
what would have to be true before doing it in production.

## Decision

### Sharded in Stage 6, but not needed today

| Mechanism | When it becomes worth it | Measured cost |
| --- | --- | --- |
| Tenant data on Postgres shards (5c), directory (5b) | one primary's write rate, connection count or storage is the bottleneck after PgBouncer, the replica and partitioning; or tenants must be isolated physically | every request resolves a placement (in memory); cross-tenant reads become scatter-gather (cost: the slowest shard); the directory is a new control plane to run |
| Online tenant migration (6), rebalance (9) | shards exist and their load diverges | ~2.8 s per tenant moved, a 16-89 ms write freeze per tenant, capture trigger ~8 us per row for every tenant not being moved (`migration-capture.json`) |
| Redis rings (5a) | one Redis node's memory or CPU is the limit (the limiter and cache are small today) | a reshard window during which state moves on first touch; client-side routing in every process |
| Hot-tenant salting (7) | one tenant exceeds what one partition / processor lane carries | K partials per window (state 1.0 -> 2.2 MB at K = 16 on the golden log), order only per bucket, a watermark stamp one flush late |

The cheap layers come first and are worth having anyway: PgBouncer (connections), the read replica (read load and
failover), time partitioning (retention without vacuum pressure). They are the order to apply in production too.

### Not sharded at all

| Component | Why not | What would change it |
| --- | --- | --- |
| ClickHouse (one node) | the analytics store is append-mostly and partitioned by day; its sizing questions are Stage 4's, and a cluster (ReplicatedMergeTree, Distributed tables) is a different stage of work | data or query load beyond one node (measured with the Stage 4 benchmarks) |
| Kafka beyond partitions | partitions are already the unit of spread; salting handles a hot key | a topic that needs more partitions than a cluster serves well, or per-tenant retention |
| The processor's state | it is keyed by Kafka partition (one lane each), not by tenant; scaling it is adding partitions and consumers | - |
| Core global tables (`dlq_meta`, `processor_checkpoint`, ...) | per Kafka partition or per dead letter, not per tenant; small | - |
| The directory | tiny (one row per tenant and shard), read from memory by every router; its outage leaves the data plane running (G32) | a tenant count where the whole map no longer fits in each process's memory (then: cache by tenant with a TTL instead of the whole map) |
| Cross-shard transactions | every request is single-tenant, so single-shard by construction; the only cross-shard writes (the rule engine's offsets) are made safe by resuming from the minimum | a feature that must change two tenants atomically (avoid it) |

## Consequences

- Every Stage 6 mechanism has a test that proves its claim and, where it has a cost, a measurement (the reports in
  `docs/generated/`). None of it is turned on in a way that changes the single-shard behaviour of a request.
- The default deployment could run with one shard (s1 = core) and the same code: the directory then holds one active
  shard and the ring places every tenant there; adding shards later is `rebalance add-shard`.
- A production decision to shard should start from the skew dashboards and the step 9 cost model, not from this
  stage's existence.
