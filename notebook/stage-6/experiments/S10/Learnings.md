# S10 Learnings: hot partitions, salting and adding partitions

Kafka spreads a topic over partitions by hashing the message key: `murmur2(key) mod partitions`. EventPulse keys
`events.raw` by tenant, so all of a tenant's events go to one partition, in order. That is good for ordering and for
the processor's per-tenant state. But when one tenant sends most of the traffic, one partition gets most of the
work, and one partition is read by one consumer at a time. That consumer becomes the limit, however many other
partitions sit idle.

How EventPulse deals with it (Stage 6, step 7):

1. **Hot list.** A tenant can be marked hot with K buckets, by an operator (`PUT /v1/admin/tenants/:id/salting`) or
   by the detector in tenant-migrator. The list lives in the directory, and ingest nodes follow it (poll or event).
2. **Salting at the producer.** A hot tenant's key becomes `tenant:bucket`, with
   `bucket = murmur3(event_id) mod K`. The same event id always gets the same bucket, so retries land on the same
   partition and dedup still works.
3. **Partial aggregates.** The processor aggregates per partition, so a hot tenant's window now has one partial per
   partition it used. The rule engine and the ClickHouse queries add the partials up.
4. **Ordering.** Order is kept within a bucket, not across buckets. Nothing in EventPulse depends on cross-event
   order (aggregates are order-insensitive, ADR 0008).

See also: `docs/hot-tenants.md`, ADR `docs/adr/0026-kafka-hot-partition-mitigation.md`, `docs/design/processor.md`
("Salted tenants"), step 7 of `docs/plans/stage-6-server-build-plan.md`. Hypothesis and predictions:
[Explanation.md](Explanation.md).

## Concepts

**Skew.** Skew is the busiest partition's rate divided by the average. A tenant with share s of the traffic on P
partitions makes the busiest partition carry at least s, so skew ≥ s × P: with 80 % on 6 partitions, at least 4.8.
Adding consumers does not help, because one partition can only be read by one consumer in a group.

**Salting spreads, but not evenly.** K bucket keys are hashed onto P partitions like any keys, so they collide.
- The expected number of partitions used is P × (1 − (1 − 1/P)^K): with P = 6, about 3.1 for K = 4, 4.6 for K = 8
  and 5.8 for K = 16.
- The busiest partition gets the largest group of buckets, not 1/K.
- Since the tenant id is fixed, the mapping is fixed too. I can compute it in advance, and every repeat lands the
  same way.

**K = 1 is not salting.** `saltedKey` returns the plain tenant id for K ≤ 1, so the key, and the partition, are the
same as unsalted.

**The merge cost.** Each partition the tenant uses adds a partial per window: more aggregate records, more
processor state, more work in the rule engine's assembler. The cost grows with the partitions used, not with K
itself, so it stops growing once every partition is used.

**Adding partitions breaks key placement.** `murmur2(key) mod P` changes when P changes. Going from 4 to 8, a key
stays only if its hash mod 8 is below 4, so about half the keys move. For a key that moved:
- its new events go to a new, empty partition while its older events may still sit unread on the old one, so a
  consumer can read new before old (per-key order is broken);
- its processor state is on the lane, or instance, of the old partition.

Producers also notice the new partitions only at their next metadata refresh, and consumers only after a group
rebalance. Kafka cannot reduce partitions, so the step cannot be undone.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| busiest partition / average (skew) | about 1-1.5 | ≈ s × P = one tenant on one partition |
| processor lag per partition | all near 0 | one partition growing = it is saturated |
| watermark lag | seconds | growing = a slow partition holds every tenant's windows back |
| `ep_ingest_salted_events_total{buckets}` | the K that was set | missing = ingest nodes did not pick up the hot list |
| partials per window, hot tenant | ≈ partitions used | far more = partials not merged (a query reads one partial) |
| golden diffs | 0 for every K | any = salting changed the result |
| per-key ordering violations after adding partitions | 0 | > 0 = keys moved while data was unread |

## Pitfalls

- **Reading the key as the tenant.** With salting the key is `tenant:bucket`. Every consumer must take the tenant
  from the envelope (step 7a's key audit).
- **Expecting K buckets to use K partitions.** They use fewer, unevenly. K larger than P only smooths the collisions.
- **Salting a tenant that needs order.** Order across buckets is gone. Fine for EventPulse's aggregates, not for
  something like a per-tenant sequence.
- **Changing K for a live tenant.** A different K maps the same event id to another bucket. A retry that straddles
  the change can land on another partition and slip past per-partition dedup (caught later by the idempotency key
  and ClickHouse dedup).
- **"Just add partitions."** It moves about half the keys, breaks per-key order across the change, scatters keyed
  state, and cannot be undone.
