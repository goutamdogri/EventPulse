# ADR 0029: Throttle rate and per-key conflation for realtime updates

- **Status:** Accepted for Stage 9.
- **Date:** 2026-12-11
- **Author:** Goutam Dogri
- **Stage:** 9, step 3 (S9-F2)
- **Affects:** `services/realtime-gateway` ([`src/core/scheduler.ts`](../../services/realtime-gateway/src/core/scheduler.ts),
  [`src/core/subscriptions.ts`](../../services/realtime-gateway/src/core/subscriptions.ts)),
  [realtime protocol](../realtime-protocol.md) §7

## Context

The processor emits an early update of an open window at most once a second per window and source partition, plus
finals and late updates. A tenant with 50 busy event types, three window specs and six source partitions produces
hundreds of cell changes per second; a hot tenant thousands. Sent as they come, every dashboard tab of that tenant
would get one frame per change:

- **Bytes and CPU on the gateway** scale with changes x subscribers. Most of them are overwritten by the next change of
  the same window a few milliseconds later.
- **The browser** parses each frame and re-renders the chart. Above roughly 10 renders a second a chart stops being
  readable and the tab's main thread is busy drawing values nobody sees.
- **Slow clients** (step 4) fall behind sooner the more frames there are.

What a dashboard needs is the current value of each window, quickly. Not every intermediate value.

## Options

### Rate

| Default | Feel | Cost |
| --- | --- | --- |
| 1 Hz | visibly steppy: a counter jumps once a second | lowest |
| **4 Hz (chosen)** | reads as live; one frame per 250 ms is under the ~100-300 ms a person notices as "lag" for a dashboard number | 4 frames/s per subscription at most |
| 10 Hz | indistinguishable from 4 Hz for numbers and line charts; animation-smooth only for things that move continuously | 2.5x the frames and renders of 4 Hz |
| per change | no added latency | unbounded: changes x subscribers |

The server maximum is `GW_RATE_HZ` (4). A client may ask for less (`max_hz`, down to 0.2): a wallboard refreshing a
big table, a background tab. Not for more: the server's cost is the limit. `GW_RATE_HZ=0` (per change) exists for
experiments (U1 compares conflated with raw delivery) and is refused in production.

### What to drop between frames

| | Latest value per key (chosen) | Every change, batched | Sampling (every n-th) |
| --- | --- | --- | --- |
| Bytes | one cell per changed key | all changes | 1/n, arbitrary values |
| Correctness for a chart | exact: the frame holds the current value of every changed window | exact | wrong: can skip the last value |
| Correctness for a log | loses transitions | exact | loses transitions |

Latest-per-key is exact for state that has a current value (a window's count). It is wrong for event streams where
every transition matters. The alerts channel (step 7) therefore conflates per alert, never across alerts, and history
comes from the Query API.

### Scheduling

| | Timing wheel, shared groups (chosen) | One timer per subscription | Flush everything every 250 ms |
| --- | --- | --- | --- |
| Timers | one `setInterval` (25 ms) | one per subscription (10k timers) | one |
| Spread | random phase per group: flat load over the period | random, but each timer has its own overhead | all frames on one tick: a 250 ms sawtooth of CPU and bytes |
| Shared work | subscriptions with the same (tenant, spec, metric, types, rate) share one dirty map and build one frame | none | none |
| Idle cost | only dirty groups are scheduled | timers fire anyway (or must be cleared and re-armed) | a walk over all subscriptions |

## Decision

- **Groups.** Subscriptions are grouped by `(tenant, channel, spec, metric, sorted types, rate)`. A group holds a dirty
  map `cellKey -> Cell` (latest wins; a cell is never replaced by a lower version), a set of removed keys, and its
  members. 1,000 tabs of one tenant on the same view cost one map and one frame build per tick. The tenant is part of
  the key, so two tenants never share a group.
- **Rate.** `effectiveRate = clamp(max_hz ?? GW_RATE_HZ, 0.2, GW_RATE_HZ)`, sent back as `rate_hz` in the snapshot.
- **Wheel.** One `setInterval(GW_TICK_MS = 25)`. A group is scheduled only when it becomes dirty, at the first slot of
  its phase grid (`phase + k x period`, `phase` random in `[0, period)`) that is not before now and after its last
  slot. Each tick flushes the groups due on it: one frame from the dirty state to every member, then the state is
  cleared. A late tick fires every due group once; no group sends twice in a row to "catch up".
- **Join.** A new member gets its snapshot from the store, then joins the group. Both happen in the same turn of the
  event loop, so no frame goes out between them. The group's pending state may repeat a cell the snapshot already has
  (same value) or remove a key the snapshot never had (a no-op for the client).
- **Metrics.** `ep_gw_updates_in_total` (changes routed to groups), `ep_gw_cells_sent_total`,
  `ep_gw_updates_sent_total`, `ep_gw_conflated_total`, `ep_gw_tick_seconds`, `ep_gw_tick_overruns_total`,
  `ep_gw_sub_send_interval_seconds`, `ep_gw_sub_groups`; recording rule
  `ep_gw:conflation_ratio:rate1m = rate(updates_in) / rate(cells_sent)`.

## Consequences

- **Bounded output.** Frames per subscription per second are at most `rate_hz` whatever the input rate. Measured
  (`tests/realtime/test/throttle.int-spec.ts`): 2,000 records/s for 10 s over 40 cells, so 40 update frames per 4 Hz
  subscriber, 11 at 1 Hz, conflation ratio 6.6. The client's view at the end equals the gateway's state.
- **Added latency.** Up to `1 / rate_hz` (250 ms) plus one tick (25 ms) between a change reaching the gateway and
  the frame. For a dashboard this is below what a person notices; anything that needs every transition or lower
  latency is not this channel's job.
- **Cheap ticks.** Tick time was about 4 µs on average on the dev stack during the integration test, with no
  overruns. Step 9 measures it at fleet scale.
- **Shared frames.** Members of a group get identical data. That makes the WS = SSE test hold by construction for
  subscriptions with the same filter. Per-member differences (backpressure, step 4) are decided after the frame is
  built, per member.
- **Found on the way.** The aggregates source called `consume(500)`, which waits up to its 1 s timeout to fill the
  batch, so live records arrived in bursts. That limited the frame rate to about 2 per second at a moderate input rate. The
  consumer now waits only for the first record (`setDefaultIsTimeoutOnlyForFirstMessage`). The integration test has a
  lower bound on frames so a regression shows.
- **Not done here.** Adaptive rates (lower `rate_hz` under load) are a step 4/9 concern; the per-member rate is fixed
  at subscribe time.
