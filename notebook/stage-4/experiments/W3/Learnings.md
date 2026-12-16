# W3 Learnings: late events, watermarks and finality

In a stream, events do not arrive in the order they happened. A phone that was offline sends an hour of clicks when it reconnects; a retry sends an event a few seconds later; two partitions are read at different speeds. If the processor groups events by **event time** (when they happened, `occurred_at`) and not by arrival time, it has to decide at some point that a window is complete enough to publish, knowing that more of its events may still come. Whatever it decides is a trade-off between **completeness** (wait longer, count more) and **latency/finality** (publish sooner, never change the number again). Late events are where that trade-off becomes visible.

How EventPulse's processor handles an event, one partition:

1. It reads the event and updates the partition's **max event time seen**.
2. The **watermark** is that max minus the allowed out-of-orderness (10 s): "I do not expect events older than this any more".
3. For each window spec (1m, 1h, 5m sliding by 1m) it finds the windows the event belongs to by its `occurred_at`, and compares each window's end with the watermark:
   - end after the watermark: the window is **open**, the event is simply counted (on time).
   - end at or before the watermark, but the watermark not yet past end + allowed lateness (2 min): the window has **fired** (a final record was published) but its state is still kept. The event is counted and a **late_update** record with a higher version is published: a correction.
   - watermark past end + 2 min: the window's state was **evicted**. The event is not counted in that window.
4. If at least one window rejected it, the event goes once to the **side output** (`events.late` -> `late_events`), with how late it was and which window specs rejected it.
5. Path A, the other way EventPulse computes aggregates, is a set of ClickHouse materialized views that add every row inserted into `events_raw`. It has no watermark and no finality: it counts every event, whenever it arrives.

See also: [W2 Learnings](../W2/Learnings.md) for versions and replacing records, [delivery semantics](../../../stage-3/learning/delivery-semantics/1.%20delivery-semantics-at-most-at-least-exactly-once.md), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Event time vs processing time

**Event time** is when the event happened (set by the client). **Processing time** is when the processor sees it. A window defined on event time gives the same answer whatever the arrival order, which is what a dashboard about "clicks per minute" means. A window on processing time is simpler (it closes when the clock says so) but changes with every delay in the pipeline. EventPulse uses event time, so it needs a rule for when a window is done: the watermark.

### Watermark (bounded out-of-orderness)

A watermark `W` is a claim: "every event with `occurred_at <= W` has arrived". It cannot be known, so it is a heuristic. EventPulse uses *bounded out-of-orderness*: `W = max occurred_at seen - 10 s`. It assumes events are never more than 10 s out of order. With several partitions the global watermark is the minimum over them; W3 uses one partition, so the watermark is exactly max - 10 s. The watermark only moves forward. Example: the max seen is 01:20:00, so `W` = 01:19:50. The 1m window [01:19, 01:20) has end 01:20:00 > W: still open. The window [01:18, 01:19) has end 01:19:00 <= W: fired.

### Firing, allowed lateness and eviction

- **Fire**: the watermark reached the window's end. The processor publishes the window's **final** record.
- **Allowed lateness** (2 min here): how long after firing the state is kept so that late events can still correct it.
- **Evict**: the watermark reached end + allowed lateness. The state is deleted. After this the window can never change again in Path B: it is **final**.

So for a 1m window the timeline is: open until W = end, correctable until W = end + 2 min, final after that.

### Lateness and how it maps to a class

The lateness of an event = `W - occurred_at`. With `W = max - 10 s`, an event that is `d` behind the stream has lateness `d - 10 s`. That is why an event 5 s behind is not late at all (lateness -5 s), one 1 min behind has lateness 50 s, one 5 min behind 290 s. For a window of size `S` the event is in, `end - occurred_at` lies between 0 and `S`. So for a 1m window:
- `d = 1 min`: the window fired if `end <= W`, i.e. if `end - occurred_at <= 50 s`: 5 out of 6 phases inside the minute. It is never evicted (that needs `end - occurred_at <= 50 s - 120 s`, impossible).
- `d = 5 min`: evicted if `end - occurred_at <= 290 s - 120 s = 170 s`, always true for a 1m window (at most 60 s).

### One event, several decisions

An event belongs to one 1m window, one 1h window and five 5m_s1m windows (sliding: size / slide = 5). Each is classified separately. An event 5 min behind is rejected by its 1m window and by the earliest two or three of its 5m windows, but counted by the later 5m windows (fired, still kept) and by its 1h window (still open). The side output gets the event once, with the list of rejected specs. So "late" is not a property of an event, it is a property of an event *in a window*.

### Finality as a product decision

"Final" here means "this number will not change any more". The allowed lateness decides when that happens: a longer lateness means more late events are counted (more complete) but numbers stay changeable longer and the processor keeps more state. A shorter one means numbers settle sooner but more events are only in the side output. Neither is "correct". It is a decision about what the dashboard promises its user: "this number is exact and fixed after 2 min" vs "this number keeps growing as stragglers arrive".

### The cost of corrections

Every accepted late event changes at least one fired window. Each changed window produces a late_update record (one more message on the aggregate topic, one more row in a ReplacingMergeTree table, one more version to collapse at read time). The cost is per changed window, not per late event: one event can correct its 1m window and one 5m window, so two records. Several late events for the same window in the same collection coalesce into one record. A rejected late event costs no aggregate record, but costs a side-output record and, if someone wants it counted, a **backfill** (recomputing the affected windows from the raw events, a separate operation).

### Path A vs Path B

- **Path A** (ClickHouse materialized views on `events_raw`): every inserted row is added to its windows' partial aggregates, at insert time. It has no idea of lateness: a row 1 h late is added to a window that closed an hour ago. It is always "complete" with respect to what was inserted, but its old windows can change at any time, without notice, so it has no finality.
- **Path B** (the processor): windows become final, late events beyond the policy are diverted, and every change is an explicit versioned record.

For the windows that late events touch, the two disagree by exactly the rejected events. That is the visible price of finality.

### Side output

A separate stream for events the main computation refused: `events.late` (Kafka) and the `late_events` table (ClickHouse, ReplacingMergeTree on the event, so a replay does not duplicate it). It holds the event, how late it was, the watermark and the rejected window specs. Nothing is lost: the events are kept for inspection, alerting ("a client is sending hour-old data") and offline correction.

## Signals and what they mean

- **Late events by outcome** (counter): events with at least one window past the watermark. `accepted` = every such window was still kept; `side_output` = at least one was beyond the lateness. Cumulative.
- **Late decisions per window spec** (counter): for each spec, late events accepted into a fired window of that spec, or rejected by it. One event can count under several specs, so these do not add up to the number of late events.
- **Late events by lateness bucket** (`<5s`, `<1m`, `<5m`, `<1h`, `>=1h`): the lateness as the processor measured it (watermark - occurred_at), not the delay the producer applied.
- **Side output by reason**: `beyond_lateness` is the normal case; `late_after_idle` means the event was late because its partition was idle; `state_limit` means the state was full, not that the event was late.
- **Emits by kind** and **re-emissions per window spec**: `late_update` records are corrections. Their total is the cost of accepting late events.
- **Global watermark** (gauge, event-time ms): only moves forward. Its distance to the wall clock is meaningless when the stream's event time is synthetic.
- **Open windows / state entries / fired / evicted**: the window lifecycle. A rejected event must not create state; an accepted one updates an entry that already exists.
- **Rows in late_events**: should equal the side-output records (one per event).
- **Path A - Path B, per window spec**: windows whose counts differ and by how much. Zero when every late event was accepted; equal to the rejected events otherwise.
- **Reference - Path A**: the SQL over `events_raw` counts everything too, so these should always be equal. A difference would be a Path A bug, not lateness.

## Pitfalls

- **Delay is not lateness.** The processor measures lateness against the watermark (max - 10 s), not against the newest event. An event 5 s behind is on time; "1 min late" is 50 s of lateness.
- **The phase inside the window matters.** An event 1 min behind is in a fired window only if its window end is within 50 s of it: whether it counts as late depends on where in the minute it falls. Averages over many events hide that each one is decided by a strict comparison.
- **Hour boundaries.** Whether the 1h window of a late event is open, fired or evicted depends on whether an hour boundary lies between the event and the watermark. With late events injected between 01:15 and 01:50, a 1 min or 5 min delay never crosses one (their 1h window is the open [01:00, 02:00)), while a 1 h delay puts them in [00:00, 01:00), long evicted.
- **More than one partition makes the boundary non-deterministic.** The global watermark depends on how far the other partitions have been read, so an event near the eviction boundary may be accepted in one run and rejected in another. W3 uses one partition to avoid that.
- **The producer can make on-time events late.** If the producer or the processor falls behind, the watermark and the producer's idea of "now" drift apart. Consumer lag has to stay near zero.
- **Reading the tables without collapsing versions.** Path B tables are ReplacingMergeTree: a window corrected by a late_update has two rows until a merge. Without `FINAL`/`argMax` a read would count the window twice.
- **Comparing open windows.** Path B and Path A only have to agree on windows that are closed. All comparisons here run after the end of input (flush), so every window is closed when it is read.
- **Event time runs 60x faster than the wall clock here.** The 2 min lateness passes in 2 s of wall time. The classification is in event time, so it does not change, but the wall-clock gaps between fire, late_update and evict on the dashboard are 60 times shorter than they would be live.
