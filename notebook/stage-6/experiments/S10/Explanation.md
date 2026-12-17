# S10 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Step 7 added salting for hot tenants and proved it correct with the golden suite. ADR 0026 has an empty table
waiting for numbers: how much skew a hot tenant causes, how much salting removes per K, what it costs in partials
and state, and what adding partitions does instead. This experiment fills that table. It will let me pick a default
K (`HOT_DEFAULT_BUCKETS`, now 8) with a reason, and decide whether adding partitions is ever an acceptable fix.

## Hypothesis

- One tenant at 80 % of the traffic saturates its partition.
- Salting spreads the load, but it loses order across buckets and needs partial aggregates to be merged.
- Increasing partitions mid-stream remaps keys, breaks per-key ordering, and moves keys away from their processor
  state.

## Predictions (written before the run)

**Hot part.** 6 partitions; 1600 events/s hot and 400/s over 9 normal tenants (44.4/s each). With Kafka's murmur2
(the client's `murmur2_random` partitioner), the fixed keys land like this:
- `s10_hot` → partition 2. K = 1 uses the same key (`saltedKey` gives the plain tenant id for K ≤ 1).
- Normals `s10_n0..8` → partitions 3, 5, 2, 4, 1, 4, 2, 5, 5 (none on 0).
- Buckets of the hot tenant per partition:
  - K = 4: p0 2, p3 1, p5 1 (3 partitions);
  - K = 8: p0 2, p1 1, p2 1, p3 2, p4 1, p5 1 (all 6);
  - K = 16: p0 3, p1 1, p2 3, p3 3, p4 3, p5 3 (all 6).

Buckets get events by `murmur3(event_id) mod K`, so the per-bucket rate is 1600 / K ± noise. Expected busiest
partition:

| K | busiest partition (events/s) | max share | skew (max / avg, avg 333) |
| --- | --- | --- | --- |
| 0 | p2: 1600 + 89 = 1689 | 0.84 | 5.1 |
| 1 | the same as 0 | 0.84 | 5.1 |
| 4 | p0: 800 | 0.40 | 2.4 |
| 8 | p3: 400 + 44 = 444 | 0.22 | 1.33 |
| 16 | p5: 300 + 133 = 433 | 0.22 | 1.3 |

Every repeat lands the same way (the keys are fixed); only the rates vary by a few %.

1. Produce skew and max share within ±10 % of the table in all repeats.
2. `partitions_used` (> 2 % of the traffic) is 6 in every run, because the normal tenants already touch 5
   partitions. The difference is in the share, not the count.
3. **Saturation.** If the processor handles less than about 1700 events/s on one partition, the hot partition's lag
   grows through the run for K = 0 and 1 while the others stay near 0. Watermark lag grows with it. With K ≥ 8 (at
   most about 450/s per partition) lag stays near 0. The detector's configured partition capacity is 2000 events/s,
   above 1700, so saturation at K = 0 is likely but not certain. If the lag does not grow, the skew numbers still
   hold, and the saturation claim is not shown at this rate.
4. Ingest p99 is the same for every K (salting is one hash per event), and normal tenants see no errors.
5. Processor state entries for the hot tenant are about proportional to the partitions it uses: 1 (K = 0 / 1), 3
   (K = 4), 6 (K = 8 / 16).

**Golden part** (the step 7b fixture: 80 % hot, 8 partitions):
- Path B diffs 0 and transitions 214 for every K; duplicates skipped 60.
- Aggregate records rise from about 2,200 (K = 0 / 1) to about 3,500-4,500 (K = 4 / 8) and 4,800-5,300 (K = 16).
- Hot partials per window rise from 1 to about 3-4.
- In the ordering suite, descents are 0 for K = 1 and > 0 for K = 4, 8, 16. The partitions used for K = 8 are
  about 5 of 8 (the step 7a finding), and for K = 16 about 7.

**Partitions part** (4 → 8 at 20 s, consumer from 30 s):
1. Keys moved: about 0.5 of 200 (murmur2 mod 8 ≥ 4 means a move), between 0.4 and 0.6.
2. The producer writes to a new partition within its metadata refresh (5 s) after the alter, so 0-5 s.
3. Ordering violations > 0. Most moved keys have their pre-alter backlog on the old partition while their newer
   messages sit on the new one when the consumer starts. So about every moved key is affected (keys_with_violations
   ≈ keys_moved), with hundreds to thousands of messages out of order.
4. Lost 0, duplicated 0: the broker loses nothing; only placement and order change.

## Setup (planned)

- Machine: 12 threads, 14 GB RAM, dev stack from `make up`: 3 Kafka brokers, `events.raw` with 6 partitions
  (RF 3, min ISR 2), one processor, ClickHouse, Postgres, Prometheus.
- Hot part:
  - Two ingest-api processes (:8001, :8002) on cpus 0,6, with `AUTH_SOURCE=postgres KAFKA_KEY_MODE=tenant
    SALTING=true HOT_LIST_POLL_MS=500`.
  - k6 on cpus 3,9,4,10, constant arrival rate.
  - The hot detector off.
- Golden part: the `tests/stream` e2e suites as in step 7b.
- Partitions part: `partitions.mjs` with the KafkaJS-compatible client (`@confluentinc/kafka-javascript`),
  idempotent producer with acks = all, metadata refresh 5 s.

## Method (planned)

1. **Hot**: K = 0, 1, 4, 8, 16 × 3 repeats, rotated. Per run: set the salting, wait 3 s, 90 s of load, measure the
   last 60 s from Prometheus (rates by partition, lag, watermark lag, state) and k6 (p99 and status per class).
2. **Golden**: both suites × 3; one summary row per repeat and K.
3. **Partitions**: 3 runs. The consumer records the partition and seq of every message, and its own counters give
   the result.
4. A prediction holds if all 3 repeats fall in the stated range; correctness ones (diffs, lost, duplicated) exactly.
5. Discard rules, decided now:
   - a hot run with `dropped_iterations` > 0 or produced rate under 95 % of 2000/s;
   - a golden run whose suites failed for a reason other than an assertion (a timeout, the stack not up);
   - a partitions run with verdict `DRIVER_ERROR` or `NOT_DRAINED`.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
