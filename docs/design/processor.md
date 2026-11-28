# The event-time processor (Path B)

`services/processor` computes, per (tenant, type), the count, the count of numeric values, and the sum, min and max of the numeric payload field over **event-time** windows: 1-minute and 1-hour tumbling, and 5 minutes sliding by 1 minute. It is Path B, compared with Path A ([path-a.md](path-a.md)) window by window.

This document is written step by step, with one section per requirement:

| Section | Requirement | Status |
| --- | --- | --- |
| Window semantics | S4-F2 (assignment), S4-F3 (fire / keep / evict) | assignment done; firing and lateness in step 4 |
| State model | S4-F2 | done |
| Watermark and lateness policy | S4-F3 | step 4 |
| Emission | S4-F4 | step 5 |
| Idempotent emission | S4-F6 | step 6 |
| Checkpoint protocol | S4-F5 | step 7 |

The code is the pure engine in `packages/windowing` (`windows.ts`, `aggregate.ts`, `key.ts`, `state.ts`, `engine.ts`) and the Kafka process in `services/processor`.

## Window semantics

These are the PRD's rules, written exactly:

- A window is **`[start, start + size)`**: half-open, in **UTC** epoch milliseconds. Window boundaries use UTC only. Display time zones are a presentation concern.
- `start` is a multiple of the window's **slide** since the epoch: `windowStart(ts, size) = ts - floorMod(ts, size)`. In UTC, 1m windows start on the minute and 1h windows on the hour.
  - `floorMod` (`((ts % size) + size) % size`) rather than `ts % size`: in JavaScript `-1 % 60000` is `-1`, so the PRD sketch `ts - ts % size` gives start `0 > ts` for a pre-epoch timestamp. Unit-tested.
- **Tumbling** (`1m`, `1h`): slide = size, so each event belongs to exactly one window.
- **Sliding** (`5m_s1m`): size 5 min, slide 1 min, so each event belongs to exactly `size / slide = 5` windows. These are `last = windowStart(ts, slide)`, then `last - slide`, and so on while `start > ts - size`. Property-tested against brute force.
- An event's window is decided by **`occurred_at`** (event time), never by when it arrives. Results are therefore the same for any arrival order (property-tested in `tests/stream/test/golden.spec.ts`).
- *(Step 4)* A window is **fired** when the global watermark is at or past `start + size`.
- *(Step 4)* Its state is **kept** until the watermark reaches `start + size + allowedLateness`. Events arriving in that period update the window and re-emit it with an incremented version.
- *(Step 4)* Events whose window state has been evicted are **late beyond the policy**. They go to `events.late` and to the `late_events` table, for inspection and offline correction.

The same window definition is used by the SQL reference ([`clickhouse/queries/reference/windows.sql`](../../clickhouse/queries/reference/windows.sql): epoch-aligned `toStartOfInterval`, fan-out to `size / slide` windows) and by Path A. That is what lets the three be compared window by window.

## State model

### What is kept

Each **source partition** owns its own state (`PartitionState`): a map from the window key to its aggregate.

- **Key:** `(tenant, type, window spec, window start)`, written `tenant|type|window|start|partition`, with `\` and `|` escaped (a tenant id may contain `|`, and the golden log has one). The source partition is part of the key because each partition's contribution is an independent **sub-aggregate**: it can be checkpointed (step 7) and replaced (step 6) on its own, and readers sum over partitions. With `KAFKA_KEY_MODE=tenant` a tenant lives on exactly one partition, so the sum is over a single row. With `KAFKA_KEY_MODE=event` it spreads over every partition. The golden test proves both give the same result.
- **Aggregate** (`Agg`): `cnt`, `valueCnt`, `sum`, `min`, `max`, `maxReceivedAt` (freshness), and `contributions` (accepted events, the input of step 5's deterministic version). `merge` is associative and commutative (property-tested), so sub-aggregates combine in any order.
- **Index by window end:** a sorted list of distinct ends, each with its set of keys. Step 4 fires and evicts by walking it from the smallest end, without scanning every entry.
- **Bound:** `PROCESSOR_MAX_KEYS_PER_PARTITION` (default 1,000,000). An event that needs a **new** key while the state is full is rejected for that window spec and counted in `ep_processor_state_limit_rejections_total{window}`. Step 4 adds the side output with reason `state_limit`. Existing keys keep updating. This is the hook for W5 (cardinality explosion).

### How big it gets

```
entries ≈ active (tenant, type) keys × Σ over window specs of (live windows per key)
bytes   ≈ entries × (≈ 360 B per entry + 2 × key length)        (ep_processor_state_bytes_estimate)
```

**Live windows per key** depends on how long a window stays in state. From step 4, that is from its first event until the watermark passes `end + allowedLateness`:

| Spec | Windows per event | Live windows per key (from step 4) |
| --- | --- | --- |
| `1m` | 1 | the open minute + `ceil((outOfOrderness + lateness) / 1m)` ≈ 1 + 3 = **4** |
| `1h` | 1 | the open hour, + the previous one during the first `outOfOrderness + lateness` of each hour ≈ **1 to 2** |
| `5m_s1m` | **5** (the sliding multiplier) | 5 overlapping open windows + 3 kept for lateness ≈ **8** |

These use the defaults: out-of-orderness 10 s, allowed lateness 2 min.

**Worked example:** 50 tenants × 20 event types, all active every minute, gives 1,000 keys.

- From step 4 (eviction): 1,000 × (4 + 2 + 8) ≈ **14,000 entries**, about 14,000 × 400 B ≈ **5.6 MB** in total over all partitions. The sliding window is 8/14 of it: the multiplier is the cost of a sliding window.
- **v1 (this step) has no eviction.** Every window since the earliest retained record stays in memory. With the 24 h retention of `events.raw` (`retention.ms=86400000`), that is 1,000 × (1,440 + 24 + 1,440) ≈ **2.9 M entries ≈ 1.2 GB**. This is why v1 is a correctness milestone, not a deployment, and why the key bound exists. Step 4 fixes it.
- Cardinality is the real driver. One tenant that sends 100,000 distinct `type` values adds 100,000 × 14 entries (W5), which is what `PROCESSOR_MAX_KEYS_PER_PARTITION` and later per-tenant limits (Stage 5) are for.

### Where the state lives (v1)

- **In memory only.** On every **assignment**, a partition starts empty and is **rebuilt from its earliest retained offset** (a seek to the beginning), whatever offset the group committed. Resuming from the committed offset would come back without the earlier records, an undercount. Kafka commits are kept for the lag metric only. The golden e2e test kills the processor after its offsets were committed and shows that the restart rebuilds the full, equal state.
- On **revoke**, the partition's state is dropped. The next owner rebuilds it the same way.
- Step 7 replaces the rebuild: state and offsets are checkpointed together in one Postgres transaction and restored on assignment.

## Operations (v1)

```bash
make proc-start                       # foreground, :8040 (services/processor/.env)
make proc-stats                       # per-partition entries, bytes estimate, events, position, dead letters
curl -s 'localhost:8040/debug/state?tenant=acme&window=1m'    # needs DEBUG_STATE=true (exposes every tenant)
```

Metrics: `ep_processor_events_total{partition}` (events per second = its rate), `ep_processor_window_assignments_total{window}`, `ep_processor_state_entries{partition,window}`, `ep_processor_state_bytes_estimate{partition}`, `ep_processor_process_batch_duration_seconds`, `ep_processor_decode_errors_total{reason}`, `ep_processor_state_limit_rejections_total{window}`, `ep_processor_dlq_total{reason}`, `ep_processor_partition_rebuilds_total`, `ep_processor_consumer_lag{partition}`.

Undecodable records are dead-lettered under consumer group `processor`. The raw sink dead-letters the same record under its own group: `events.dlq` gets two records (headers tell them apart), and `dlq_meta` keeps one row per source record (the second insert is counted as a duplicate).
