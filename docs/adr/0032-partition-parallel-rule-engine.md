# ADR 0032: A partition-parallel rule engine

- **Status:** Accepted for Stage 7.
- **Date:** 2026-12-07
- **Author:** Goutam Dogri
- **Stage:** 7, step 6c (S7-F4)
- **Affects:** `services/processor` (aggregates.out partitioning), `services/rule-engine` (ownership, fencing),
  `db/shard-migrations/0007_rule_engine_owners.sql`, the rule-engine chart (KEDA)
- **Replaces:** the single advisory-lock leader of Stage 5 (S5-F7, [rule-engine.md](../rule-engine.md))

## Context

S7-F4 asks for KEDA on Kafka lag for the rule engine, with maximum replicas bounded by partitions. Until now one
engine held a Postgres advisory lock and consumed every partition of `aggregates.out`; a second replica only waited
for the lock. Scaling it on lag would add standbys, never throughput.

Two things made the single leader necessary:

1. **A tenant's window was spread over partitions.** The processor keyed `aggregates.out` by the window key
   (`tenant|type|window|start|src_partition`), so the partials of one tenant window (one per `events.raw` source
   partition, up to K more for a salted tenant) landed on different partitions. Only an instance reading every
   partition could add them up.
2. **Writes were not fenced per partition.** Correctness after a crash relied on the persisted rule states, the
   transitions' primary key and the offsets saved in the same transaction (one writer at a time by construction).

## Decision

1. **Tenant-partitioned `aggregates.out`.** The processor sets the partition explicitly:
   `partition = murmur2(tenant_id) mod P`, Kafka's default hash of the tenant string (`packages/kafka-config`
   `tenantPartition`, tested against the Java client's vectors), so any tool can compute it. The record key stays
   the window key: a key still always lands on one partition (its tenant's), so the sinks' dedup, version
   replacement and compaction are unchanged. Records carry the header `ep-agg-partitioning: tenant`.
2. **The engine is a normal consumer-group member.** No leader lock. Each instance owns the partitions the group
   assigns it and evaluates only the rules of the tenants of those partitions (`Evaluator.tick(owns)`). Per
   partition state (open windows, the evaluation watermark's input, positions) is kept on assignment and dropped
   on revocation. A rule references one tenant, so one partition; there are no global rules (the rule schema has
   no cross-tenant form), so nothing needs another partition.
3. **Fencing per partition.** `rule_engine_owners (topic, partition, owner_id, claim_token, generation)` on every
   shard. On assignment an instance claims its partitions (new token, `generation + 1`, an atomic upsert per row)
   before it reads where to resume. Every write transaction first reads its claim rows `FOR SHARE` and rolls back
   with `FencedError` if one carries another token. A zombie (a paused process whose partitions moved during a
   rebalance) cannot commit a transition, a state or an offset after the new owner claimed; the row lock orders a
   claim after a write in flight, and `idle_in_transaction_session_timeout` (10 s) bounds how long a stalled writer
   can hold it. The idempotent transitions (ADR 0018) stay the second line of defense.
4. **Resume point of rules without a cursor.** The evaluation watermark is saved with the offsets
   (`rule_engine_offsets.eval_watermark_ms`, same transaction). A new owner starts a rule that has no alerts row
   (it never left OK) after that watermark: those windows were evaluated by the previous owner and their data lies
   before the saved offset. Without it the rebalance test fired an absence rule one window early.
5. **KEDA** scales the Deployment on the `rule-engine` group's lag, `maxReplicaCount` = the partitions of
   `aggregates.out` (render-time guard, step 6b).

## Consequences

- The engine scales to the partitions of `aggregates.out` (6 locally). A hot tenant cannot be spread over engines
  (all its windows are on one partition); aggregates are small (one record per window per source partition per
  version), so a tenant's partials are not a throughput problem: measured in [autoscaling.md](../design/autoscaling.md).
- Each instance's evaluation watermark is the minimum over its own partitions, so one slow partition holds back only
  its owner's tenants (before: everyone's). When an instance gains a partition its watermark is recomputed from
  scratch (it may go back; the rules' cursors never do), so a partition behind the others is not closed early.
- **Watermark punctuation** (added after the k3d scale-out test, Stage 7 step 6b): a partition carries only its own
  tenants' records, so the partitions of quiet tenants stopped moving their owner's watermark and their windows
  never closed (6 engines: the smoke alert never fired). The processor sends a watermark-only record
  (`kind: watermark`, `AGG_PUNCTUATION_MS`) to every partition when its published watermark advances; the engine
  moves that partition's watermark, the agg sink and the test readers skip it.
- Every instance reads every `config.changed` (one group per instance, no commits) and keeps every rule definition;
  only the owner of a tenant's partition writes for it.
- Partition count is part of the mapping: adding partitions to `aggregates.out` moves tenants. Like the migration
  below, it is a drain-and-switch operation ([runbook](../runbooks/rule-engine-partitioning.md)).
- Migration: records written before tenant partitioning sit on other partitions. The chosen procedure drains
  `aggregates.out` with one engine before scaling out (the runbook); `ep_rule_engine_misplaced_records_total` must be
  0 before a second instance runs. The plan's alternative (a marker offset per partition with single-owner
  semantics until every partition passes it) was not built: more code, used once.
- `ep_rule_engine_is_leader` and `/debug/stats.is_leader` were kept for old dashboards and tests until the Stage 7
  close-out, which removed them (the rule-engine dashboard plots `ep_rule_engine_assigned_partitions`). New metrics: `ep_rule_engine_assigned_partitions`,
  `ep_rule_engine_fenced_writes_total`, `ep_rule_engine_partition_claims_total`, `ep_rule_engine_misplaced_records_total`.

## Alternatives considered

- **Keep the leader, scale vertically.** No answer to S7-F4; one engine's CPU is the ceiling.
- **Shuffle partials to the owner inside the engine** (a second topic keyed by tenant). Adds a hop and a topic for
  what the processor can do by choosing the partition.
- **Key `aggregates.out` by tenant.** Same placement, but the key is what compaction and the sinks' version
  replacement use: they would keep one record per tenant. The partition is set explicitly instead.
- **Fence with the Kafka group generation.** The client library does not expose it to the rebalance callback in the
  KafkaJS-compatible API; a token in Postgres also covers writes from the timer and from rule changes.

## Tests

`tests/rules/test/partitioned.e2e-spec.ts`: the claim CAS; the golden with 1 and 3 engines on 6 partitions (every
transition and action exactly once); 3 engines with one killed and one stopped mid-stream; a zombie whose held write
is fenced. The Stage 5 rules suite (golden, replay, every crash point, reload, storm, the cross-shard crash) passes
unchanged; `tests/autoscaling` (k3d) scales the engine on lag and runs the alert path end to end.
