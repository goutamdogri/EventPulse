# ADR 0011: Watermark and lateness defaults: 10 s out-of-orderness, 2 min allowed lateness, 30 s idle timeout

- **Status:** Accepted as a starting point. To be confirmed or replaced with the W3 / W4 measurements.
- **Date:** 2026-11-28
- **Author:** Goutam Dogri
- **Stage:** 4 (Stream Processing and Analytics), requirement S4-F3
- **Affects:** `services/processor/src/config.ts`, `packages/windowing/src/watermark.ts`, `packages/windowing/src/engine.ts`

## Context

The processor closes event-time windows on a watermark: the highest event time seen in each partition minus a bound on out-of-orderness, with the global watermark taken as the minimum over the active partitions. A closed window is kept for an allowed lateness, so late events still update it. Events later than that go to a side output (`events.late`). The PRD asks for defaults of 10 s and 2 min, configurable, and asks that they be measured.

Three settings decide the trade-off:

| Setting | Too low | Too high |
| --- | --- | --- |
| `OUT_OF_ORDERNESS_MS` | Normal disorder (batching, retries, partitions read at different speeds) makes events "late": more re-emissions, and windows close before their data is in | Every window closes later: the dashboard's final numbers arrive later (freshness) |
| `ALLOWED_LATENESS_MS` | Ordinary stragglers (a mobile client reconnecting, a producer retry) are dropped to the side output, and the aggregates under-count | More windows stay in memory (state grows linearly with it: `docs/design/processor.md`, state model), and a "final" result keeps changing for longer |
| `IDLE_TIMEOUT_MS` | A briefly quiet partition is declared idle, and its next events are late (`late_after_idle`) | One quiet partition holds every window open for that long |

## What the disorder actually is

There are two different delays, and only one of them is the watermark's business:

1. **Client lateness:** `received_at − occurred_at`, measured at the API by `ep_event_lateness_seconds` (Stage 3, S3-F8). It includes client clocks, offline buffering and network time. It does **not** by itself make an event late for the processor. What matters is whether the event arrives **after newer events of the same partition** did.
2. **Disorder within a partition:** how far behind the partition's newest event an event arrives. That is what `OUT_OF_ORDERNESS_MS` bounds, and what `ep_processor_late_events_total{bucket}` shows: the lateness behind the watermark, bucketed `<5s`, `<1m`, `<5m`, `<1h`, `>=1h`.

When this ADR was written there were no production measurements: the Stage 3 histogram is empty in the lab's Prometheus. The defaults are therefore reasoned, and this ADR names the measurements that must confirm them.

## Decision

| Setting | Default | Why |
| --- | --- | --- |
| `OUT_OF_ORDERNESS_MS` | **10 s** | The pipeline's own disorder (API micro-batching, producer `linger.ms`, retries with backoff up to seconds, six partitions read concurrently) is in the sub-second to few-second range. 10 s covers it with margin while adding only 10 s to the time a window's final result appears. |
| `ALLOWED_LATENESS_MS` | **2 min** | It absorbs the stragglers that are part of normal operation (a client retrying after a timeout, a reconnect), without keeping windows open for long. In the state model it costs about 3 extra 1-minute windows per key and about 3 extra 5-minute sliding windows per key. Anything later is not lost: it is in `late_events` for an offline correction. |
| `IDLE_TIMEOUT_MS` | **30 s**, and only when the partition is **caught up** | Long enough that a burst-then-pause producer is not declared idle between bursts. The caught-up condition prevents the worst error: declaring a *slow* partition idle and its backlog late. |
| `IDLE_ADVANCE` | **off** | When every partition is idle, the watermark holds (Flink's behavior). The windows of the last burst then wait for the next event rather than closing on the wall clock. That is safe, but slow to finalize on a quiet system. `processing-time` is available when finality on the wall clock matters more than a slow producer's data. |

## How to confirm or replace them (W3, W4)

1. Run realistic traffic and read `ep_processor_late_events_total` per bucket. If `outcome="side_output"` is more than a small share of events, the lateness is too low (or a client is broken: check `late_events` by tenant). If almost everything late falls in `<5s`, the out-of-orderness could be lowered for faster finals.
2. Compare `ep_event_lateness_seconds` (API) with the processor's buckets. A long tail at the API that does not appear in the processor means disorder within partitions is small, whatever the clients' clocks say.
3. W4: stop one partition and watch `ep_processor_watermark_lag_seconds` and `ep_processor_partition_idle`. The lag should stop growing after `IDLE_TIMEOUT_MS`.
4. Record the numbers here, with the traffic shape they were measured under.

## Consequences

- With these defaults, a window's final result is available about 10 s after its end (plus up to one `TIMER_TICK_MS`). It can still change for 2 minutes after that.
- Events more than 2 minutes behind the watermark are never counted in the windows that rejected them. They are visible in `events.late` / `late_events` with their lateness and the rejected windows, and are counted in `ep_processor_side_output_total{reason}`.
- Changing these values on a running system changes which events are late from then on. It does not change already-evicted windows: a backfill does that (step 6).
