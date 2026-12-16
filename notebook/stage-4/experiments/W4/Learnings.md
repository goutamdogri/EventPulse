# W4 Learnings: idle partitions, skewed partitions and the global watermark

A Kafka topic is split into partitions, and the processor reads all of them. Each partition has its own idea of how far event time has got (its watermark), but a window like "clicks from 10:00 to 10:01" can contain events from every partition. So the processor may only close that window when **every** partition has moved past 10:01. That is why the global watermark is the **minimum** of the partition watermarks. The minimum is safe, but it also means the slowest partition decides for everybody. W4 looks at the two ways a partition becomes "the slowest": it receives nothing at all (idle), or it receives so much that the processor cannot keep up with it (hot).

What happens in EventPulse's processor, step by step:

1. Every event updates its partition's **max event time**. The partition watermark is that max minus 10 s.
2. The **global watermark** is the minimum over the partitions that count, and it never goes back.
3. A window fires when the global watermark passes its end, and is evicted 2 min later. Eviction also frees the dedup ids older than the horizon.
4. If one partition gets no events, its watermark stops. Without idle detection, the minimum stops too: no window fires, nothing is evicted, and state keeps growing as new event-minutes open new windows.
5. With idle detection, a partition that has been silent for `IDLE_TIMEOUT_MS` **and** has read everything (caught up) is left out of the minimum. The watermark jumps to the minimum of the others and everything that was waiting fires at once.
6. When the idle partition gets an event again, it rejoins the minimum. It cannot pull the watermark back, so its old events may now be late, and they go to the side output.
7. With skew, one partition gets most of the events. All partitions share one process and one event loop, so the hot partition uses most of the processing time. If the process cannot keep up, the hot partition falls behind, its watermark lags, and it becomes the minimum.

See also: [W3 Learnings](../W3/Learnings.md) for watermarks, lateness and the side output, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Why the global watermark is a minimum

Suppose partition 0 has seen events up to 10:05 and partition 1 only up to 10:01. If the processor used the maximum (10:05) it would close the window 10:02-10:03 now, but partition 1 may still hold events from 10:02 that it has not read yet. Those would arrive "late" only because one partition was read more slowly. The minimum (10:01) waits for them. The price: one stuck partition stops every window of every tenant, not only its own.

### Idle partition

A partition with no new events. With keying by tenant, a partition can go idle simply because the tenants that hash to it are quiet (night time in their region, a small customer). Nothing is wrong with the data, but the watermark minimum cannot tell "no events" from "events not read yet".

### Idleness detection, and why "caught up" matters

EventPulse calls a partition idle when two things hold: no event for `IDLE_TIMEOUT_MS` of wall clock (default 30 s), **and** its read position has reached the log end. The second condition separates "quiet" from "slow": a partition with unread records is not idle, it is behind, and treating it as idle would declare its unread events late. Example: partition 2 stops receiving at 10:00:00 (wall). At 10:00:30 it has been silent for 30 s and the processor has read all of it, so it is flagged idle and leaves the minimum.

### The cost of the timeout

The timeout is a trade-off:
- **Short** (5 s): the watermark is frozen for at most about 5 s, but a partition that is just briefly quiet (a pause between bursts) is declared idle, and when it resumes its events may be late.
- **Long** (30 s or more): fewer false "idle" decisions, but every real silence freezes all windows for that long.
- **Off**: correct in the strict sense (nothing is ever declared late because of idleness), but one quiet partition can stop the whole pipeline indefinitely.

### Reactivation and late events

When an idle partition gets an event again it rejoins the minimum. If that event is old (a device that was offline sends what it recorded), the watermark has already moved on without it, so its windows may be evicted: the event is late beyond the policy and goes to the side output. EventPulse marks the side-output record of the event that reactivates the partition with `late_after_idle`, so an operator can see that idleness, not a slow client, caused the lateness. The flag is decided per event, as "was this partition idle just before this event", so only the first event after the silence carries it. The rest of the backlog arrives when the partition is active again and is marked `beyond_lateness`.

### IDLE_ADVANCE (when every partition is idle)

If all partitions are idle, there is no minimum to follow. By default (`off`) the watermark holds, so the last windows stay open until traffic resumes. `processing-time` moves it on the wall clock instead. W4 always has at least two active partitions, so this setting does not come into play.

### What a frozen watermark costs

While the watermark does not move:
- **No window fires**: the dashboard shows only early (provisional) numbers for everything after the freeze point.
- **State grows**: each new event-minute opens new windows (here 25 types x 1m, plus sliding 5m windows), and none are evicted.
- **The dedup index grows**: event ids are forgotten only when the watermark passes their horizon (1 h 2 min of event time).
- **A burst follows**: when the watermark finally jumps, every window of the frozen period fires at once, so many final records are published in a few hundred milliseconds.

### Hot partition (skew)

A partition that gets a much bigger share of the traffic than the others. With keying by tenant, one large tenant puts all its events on one partition (the key decides the partition), and that cannot be fixed by adding partitions: one key always goes to one partition. Its share = the tenant's share + its fair share of everybody else. Example: 80 % for one tenant, the other 20 % spread over 3 partitions, so the hot partition gets 80 % + 20 % / 3 ≈ 87 %.

### Why a hot partition dominates processing time

One processor instance owns all three partitions here and runs JavaScript on one thread. Batches from the three partitions take turns on that thread. The hot partition has the most batches, and the biggest ones (up to `CONSUMER_MAX_BATCH_SIZE` = 1,000 records), so it takes most of the busy time. Part of each batch's cost does not depend on its size (advancing the watermark, firing, collecting, flushing the outbox). So many small batches from the cold partitions cost more per event than the hot partition's big batches, and the busy share of the hot partition can be a bit lower than its event share.

### Saturation and the watermark

If the processor cannot handle the incoming rate, the hot partition is the one that falls behind (it has the most to read). Its position lags, so its max event time lags, so its watermark is the lowest, and the global watermark follows it. That delays every window of every tenant, including the cold tenants on other partitions. This is the hot-partition problem that comes back in Stage 6 (more instances: a partition can still only be owned by one, so one hot key is still one bottleneck).

### Kafka's partitioner and key distribution

The producer computes the partition from a hash of the key, modulo the number of partitions. With 20 tenants and 3 partitions, "uniform" traffic per tenant does not mean uniform traffic per partition: a partition may get 8 tenants and another 5. On average each gets 20 / 3 ≈ 6.7 tenants, but with so few keys a spread of a couple of tenants either way is normal.

## Signals and what they mean

- **Watermark per partition and global** (gauges, event-time ms): the global one should track the lowest active partition. A flat global line while a partition's line climbs means the minimum is held.
- **Watermark spread** (fastest active partition - global): near the out-of-orderness when all move together; it grows by the event-time speed while the watermark is frozen (60 event-seconds per wall second here).
- **Partition idle flag** (gauge 0/1): 1 = left out of the minimum.
- **Open windows, state entries, dedup ids** (gauges): grow while the watermark is frozen, drop when it moves.
- **Finals per second**: steady while the watermark moves, zero while frozen, a burst when it jumps.
- **Events, busy time and lag per partition**: the shares show the skew. Busy time per second summed over partitions close to 1 means the event loop is saturated. Lag that keeps growing on one partition means that partition is the bottleneck. These are counters (events, busy) and a gauge (lag).
- **Side output by reason**: `late_after_idle` and `beyond_lateness` after a partition returns with old events.
- **Process CPU and event-loop lag**: CPU near one core means saturated. A large event-loop lag also delays the timers (the watermark tick, idle detection, lag polling), so idle detection itself is late under load.

## Pitfalls

- **Idle detection needs "caught up".** A partition that is silent because the processor has not read it yet is not idle. Under saturation, a lagging partition is never flagged idle, which is correct.
- **The timeout is wall clock, the windows are event time.** With event time running 60x faster than the wall clock, a 30 s timeout freezes 30 event-minutes of windows. Live, with real time, the same timeout freezes 30 seconds of windows. The state growth in W4 is therefore much larger than it would be live for the same timeout.
- **Reactivation labels only the first event.** Counting only `late_after_idle` underestimates how many events idleness pushed to the side output; the rest are `beyond_lateness`.
- **Tenant hashing with few tenants is uneven.** A "uniform" run can still have one partition with noticeably more traffic. The measured shares have to be read before comparing with the hot run.
- **One instance owns all partitions here.** With several instances (Stage 6) the hot partition still belongs to one instance, and the global watermark is shared through checkpoints, so a lagging hot partition still holds back everybody's windows.
- **The producer can become the bottleneck at high rates.** If the producer cannot send 8,000 events/s, the "high rate" run is not one. The produced rate is recorded per run (`events_per_s`).
- **Sampling every second** can miss very short spikes (a burst of finals that takes 300 ms lands in one sample, a lag spike of half a second may not show).
