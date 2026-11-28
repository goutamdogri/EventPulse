# The event-time processor (Path B)

`services/processor` computes, per (tenant, type), the count, the count of numeric values, and the sum, min and max of the numeric payload field over **event-time** windows: 1-minute and 1-hour tumbling, and 5 minutes sliding by 1 minute. It is Path B, compared with Path A ([path-a.md](path-a.md)) window by window.

This document is written step by step, with one section per requirement:

| Section | Requirement | Status |
| --- | --- | --- |
| Window semantics | S4-F2 (assignment), S4-F3 (fire / keep / evict) | done |
| State model | S4-F2 | done |
| Watermark and lateness policy | S4-F3 | done |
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
- A window is **fired** when the global watermark is at or past `start + size` (inclusive: `end <= watermark`).
- Its state is **kept** until the watermark reaches `start + size + allowedLateness`. Events arriving in that period update the window and re-emit it with an incremented version (the emission is step 5).
- Events whose window state has been evicted are **late beyond the policy**. They go to `events.late` and to the `late_events` table, for inspection and offline correction.

The same window definition is used by the SQL reference ([`clickhouse/queries/reference/windows.sql`](../../clickhouse/queries/reference/windows.sql): epoch-aligned `toStartOfInterval`, fan-out to `size / slide` windows) and by Path A. That is what lets the three be compared window by window.

## Watermark and lateness policy

### Definitions

- **Watermark:** a statement that event time has progressed to `W`: events with timestamps at or below `W` are not expected any more. It is a heuristic, *bounded out-of-orderness*:
  - **partition watermark** = the highest `occurred_at` seen in the partition − `OUT_OF_ORDERNESS_MS` (default 10 s). It is −∞ before the partition's first event.
  - **global watermark** = the **minimum** over the active partitions. It is the minimum because a window holds events from every partition, so it may only close when *every* partition has moved past its end.
  - **Monotonic:** the global watermark never goes back (`max(previous, computed)`). A slow partition can hold it, but never pull it back.
- **Allowed lateness** (`ALLOWED_LATENESS_MS`, default 2 min): how long a fired window keeps its state, so late events can still update it.
- **Classification** of each window an event belongs to, with `W` the global watermark at the moment the event is processed and `L` the lateness:

| Condition | Class | What happens |
| --- | --- | --- |
| `end > W` | on time | merged |
| `end <= W < end + L` | late, within policy | merged into the fired window (re-emitted in step 5); counted `ep_processor_late_events_total{outcome="accepted"}` |
| `end + L <= W` | late, beyond policy | **not** merged (its state is gone, or would be). The event goes to the side output **once**, listing the window specs that rejected it. An event can be accepted by its 1h window and rejected by its 1m window. |

- **Firing and eviction** run after every batch and on every `TIMER_TICK_MS` tick (default 1 s), so windows close even when no event arrives. They walk the state's index by window end: fire `end <= W`, evict `end + L <= W`.

### Idle partitions

The minimum makes one silent partition stop the clock for everybody: no window fires, state grows without bound (W4). So a partition is **idle**, and left out of the minimum, when both of these hold:

- it has had no event for `IDLE_TIMEOUT_MS` (default 30 s, wall clock), **and**
- it is **caught up**: its position has reached the log end, checked every tick with the partition offsets.

The second condition matters. Silence with a backlog means the processor is slow, not that the partition is quiet, and treating it as idle would declare its unread events late.

- **Reactivation:** the next event of an idle partition puts it back in the minimum. It cannot pull the watermark back, so its old events may now be late. They are side-output with reason `late_after_idle`, which tells the operator that the cause was idleness, not a slow client.
- **Every partition idle:** the watermark **holds** (`IDLE_ADVANCE=off`, the default, and Flink's behavior). The windows of the last burst then stay open until traffic resumes, which is noticeable on a quiet dev pipeline. `IDLE_ADVANCE=processing-time` moves the watermark on the wall clock − `OUT_OF_ORDERNESS_MS` instead. Windows then close without traffic, at the price of declaring late whatever a slow producer still sends. That is a product choice, documented and not the default.
- `WATERMARK_IDLE_DETECTION=false` turns detection off to show the freeze (W4, asserted in `tests/stream/test/late.e2e-spec.ts`).

### Worked example (1m windows, out-of-orderness 10 s, lateness 2 min)

Events arrive in the order shown, in a single partition. Times are event times in seconds.

| Arrives | Max seen | Watermark | Effect |
| --- | --- | --- | --- |
| events at 0, 10, ..., 50 | 50 | 40 | window [0, 60) open |
| event at 60 | 60 | 50 | [60, 120) opens |
| event at 70 | 70 | **60** | **[0, 60) fires** (end 60 <= 60) and is kept until the watermark reaches 180 |
| event at **55** (15 s behind the max) | 70 | 60 | [0, 60) is fired but within lateness (60 <= 60 < 180): **merged**, re-emitted with a higher version (step 5) |
| events at 80 ... 190 | 190 | 180 | [60, 120) fired at 120; at 180, **[0, 60) is evicted** (60 + 120 <= 180) with its final aggregate |
| event at **10** (3 min behind the watermark) | 190 | 180 | [0, 60): 60 + 120 <= 180, **beyond the policy**: not merged; side output with `lateness_ms` 170 000 and `rejected_windows` [1m]. Its 1h window [0, 3600) is open and counts it. Of its 5m windows, the one ending at 60 rejects it and the ones ending at 120 ... 300 count it. |

### Determinism and the cross-partition caveat

Within a partition the order of events is fixed, so the classification is deterministic. The **global** watermark, though, depends on how far the *other* partitions have been read when an event is processed. So whether an event lying **right at** the eviction boundary goes to the side output can differ between two runs that read the partitions at different speeds.

Final aggregates **are** deterministic for every event whose disorder is within `OUT_OF_ORDERNESS_MS + ALLOWED_LATENESS_MS`. The property tests check exactly this (`tests/stream/test/order-property.spec.ts`, 250 runs each, with the late path proven exercised):
- any arrival order with disorder up to the out-of-orderness gives the reference aggregates and no side output;
- the same holds up to out-of-orderness + lateness;
- beyond that, every event is counted or side-output, never lost.

### Watermark across instances, and on rebuild

- The tracker covers the partitions **this** instance owns. If the group has more members, their partitions are not in the minimum: a warning is logged and `ep_processor_watermark_partial` is 1. Until step 7 shares watermarks through `processor_checkpoint`, run one processor per group.
- **Rebuild resets event time:** v1 rebuilds from the earliest offset on every assignment, so when the last partition is revoked (the client rebalances eagerly), the tracker starts over at −∞. Otherwise the replayed history would meet a watermark that had already moved on, and be side-output as "late".

### Side output

| | |
| --- | --- |
| Topic | `events.late` (partitions = `events.raw`, retention 14 d), Avro `events.late-value` ([`schemas/events-late/v1.avsc`](../../schemas/events-late/v1.avsc)) |
| Record | the event (ids, times, payload, value), `watermark_ms`, `lateness_ms` (watermark − occurred_at), `rejected_windows`, `reason` (`beyond_lateness` / `late_after_idle` / `state_limit`), `processor_id`, source topic / partition / offset, `emitted_at` |
| Key | `tenant\|event_id`: a replay produces the same key |
| Delivery | acknowledged before the batch's offsets can advance: at least once (exactly-once storage comes from the table below) |
| Table | `late_events` (sink-clickhouse role `late`, group `sink-clickhouse-late`), `ReplacingMergeTree` on `(tenant_id, occurred_at, event_id)`, TTL 30 days: copies collapse, exact under `FINAL` |

### Metrics

`ep_processor_watermark_ms{scope="global"|"partition"}`, `ep_processor_watermark_lag_seconds` (wall clock − global watermark), `ep_processor_partition_idle{partition}`, `ep_processor_open_windows{window}`, `ep_processor_fired_windows_total{window}`, `ep_processor_evicted_windows_total{window}`, `ep_processor_late_events_total{bucket,outcome}` (buckets `<5s`, `<1m`, `<5m`, `<1h`, `>=1h`, matching the W3 injections), `ep_processor_side_output_total{reason}`, `ep_processor_watermark_partial`. `/debug/stats` shows the global and per-partition watermarks, idle and caught-up flags, and per-partition fired / evicted / open counts.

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

- With eviction (step 4 onwards): 1,000 × (4 + 2 + 8) ≈ **14,000 entries**, about 14,000 × 400 B ≈ **5.6 MB** in total over all partitions. The sliding window is 8/14 of it: the multiplier is the cost of a sliding window.
- Without eviction (step 3, or `ALLOWED_LATENESS_MS` set huge), every window since the earliest retained record stays in memory. With the 24 h retention of `events.raw` (`retention.ms=86400000`), that is 1,000 × (1,440 + 24 + 1,440) ≈ **2.9 M entries ≈ 1.2 GB**. That is why the key bound exists.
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
