# ADR 0026: Hot tenants are salted at the producer; the windows are merged from per-partition partials

- **Status:** Accepted for Stage 6.
- **Date:** 2026-12-05
- **Author:** Goutam Dogri
- **Stage:** 6, requirement S6-F7 (steps 7a, 7b)
- **Affects:** `packages/kafka-config` (saltBucket, the key), `packages/shard-router` (hot list), `services/ingest-api`,
  `services/tenant-migrator` (hot detector), `services/processor` (the stamped watermark), `services/rule-engine`
  (merge metrics), [hot tenants](../hot-tenants.md), [processor design](../design/processor.md)

## Context

`events.raw` is keyed by tenant (`KAFKA_KEY_MODE=tenant`), so one tenant is one partition and one processor lane. A
tenant that sends more than a partition (or a lane) can carry slows everyone who shares that partition, and adding
partitions does not help: the tenant still has one key. Stage 4 already made the processor emit one partial aggregate
per source partition, and every reader (Path B, the rule engine) sums them; so spreading a tenant over several
partitions is a question of keys, not of aggregation.

## Options

1. **Salting (chosen)**: key `tenant:bucket`, `bucket = murmur3(event_id) mod K`, for tenants in a hot list (auto
   detected above a share of one partition's capacity, or set by an operator). The producer changes; every consumer
   already reads the tenant from the envelope (audited in 7a). Retries keep their partition (same `event_id`, same
   bucket) while K does not change.
2. **Tenant-aware partitioner**: the producer picks the partition explicitly, e.g. `(hash(tenant) + bucket) mod P`.
   Uses exactly `min(K, P)` partitions (salting can put two buckets on one partition, below), but couples the producer
   to the partition count: adding partitions moves every hot tenant's events at once.
3. **Dedicated topic per hot tenant**: full isolation and its own partition count, but a new topic, consumer group,
   processor and sink path per tenant, and moving a tenant in or out is a migration of its stream.
4. **More partitions**: helps tenant count, not a single tenant's rate.

## Decision

Salting with K in {1, 2, 4, 8, 16, 32} per tenant in a directory hot list (`hot_tenants`, every change an epoch +
audit + `config.changed kind=hot_list`). The processor keeps per-partition partials (no change to state or keys);
Path B and the rule engine merge per (tenant, type, window, start) by summing the latest version of each
`src_partition` partial (min / max with min / max), as since Stage 4.

### The watermark stamp (found by the step 7b golden test)

A merged window is only correct if the reader waits for every partial. The rule engine closes a window when its
evaluation watermark (minimum over aggregates.out partitions of the highest `watermark_ms` seen on each) passes
`window_end + grace`. Until 7b the processor stamped each record with the global watermark **at build time**; but its
lanes publish on their own schedule, so on one output partition a lane could publish records stamped W before another
lane published the final of an older window. With K buckets one tenant window has partials from up to K lanes: the
golden test at K = 8 and 16 saw ~4400 partials arrive after their window was evaluated.

The processor now stamps `watermark_ms` with its **published watermark**: the minimum over its lanes of the
fired-up-to watermark at which each lane last had nothing unsent. A record stamped W is published after every final,
from any lane of the instance, of a window ending at or before W. A lane's own value is its previous completed flush,
never the send in progress. The cost is one flush of lag in the stamp. With several processor instances the stamp
covers each instance's own lanes; `RULE_EVAL_GRACE_MS` covers the rest (as before).

## Consequences

- **Correctness:** the golden test passes for K = 1, 4, 8, 16: Path B equals the SQL reference for every (tenant,
  type, window), Path A is unchanged, duplicates (same `event_id` re-sent) are counted once, and the rule engine fires
  exactly the transitions of the unsalted run (`docs/generated/golden-salted.json`).
- **Ordering:** per bucket only; a salted tenant's events across buckets reach consumers out of order
  (`tests/stream/test/ordering-salted.e2e-spec.ts`). Nothing depends on cross-event order (ADR 0008).
- **Dedup:** per partition still works (same `event_id`, same bucket). A K change can put a duplicate on another
  partition; the ingest idempotency key and ClickHouse dedup catch it (guarantee change at the close-out).
- **Cost:** a hot window has up to K partials: processor state and aggregates.out records grow with K. Measured on
  the golden log (hot tenant at 80 %, 8 partitions): window entries / aggregate records 2187 unsalted, 4191 at K = 4,
  4562 at K = 8, 4791 at K = 16; estimated state bytes 1.0 MB -> 2.2 MB.
- **Buckets share partitions:** the partitioner hashes the bucket keys, so K = 8 used 5 of 8 partitions in step 7a's
  measurement (the busiest with 40 % of the tenant), and the golden runs used 6 of 8 at K = 8 and 16. A K of 2-4 x
  the partition count narrows the gap; option 2 would close it.
- **Metrics:** `ep_agg_partials_per_window{tenant_class}`, `ep_agg_merge_lag_seconds{tenant_class}` (rule engine),
  `ep_processor_state_entries{partition,window}` for the state growth.

## When a dedicated topic is better

When one tenant needs more than the topic's partitions can give, or needs its own retention / ordering / consumers.
Numbers come from experiment S10 (Appendix B knobs: `HOT_DEFAULT_BUCKETS`, `HOT_TENANT_SHARE`, `SALTING`).

| K | partitions used (8) | hot partition share | processor events/s | lag at saturation |
| --- | --- | --- | --- | --- |
| 1 | (S10) | (S10) | (S10) | (S10) |
| 8 | (S10) | (S10) | (S10) | (S10) |
| 32 | (S10) | (S10) | (S10) | (S10) |
