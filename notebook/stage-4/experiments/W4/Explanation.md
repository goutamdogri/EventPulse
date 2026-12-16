# W4 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what one unusual partition does to the whole processor. A partition that goes silent can stop the global watermark for everybody, and a partition that gets most of the traffic can use most of the processing time and, if the processor falls behind, hold back the watermark too. This matters now because the processor has idle detection with a 30 s default timeout that I have never measured, and because EventPulse keys events by tenant, so one big tenant is exactly a hot partition. Once I know the answer I can explain what idle detection buys and costs (freeze time against events declared late), choose the timeout with numbers, and describe the hot-partition problem precisely enough to come back to it in Stage 6, when there are several processor instances.

## Hypothesis

An idle partition freezes the global watermark, so windows never close and state grows, until idle detection removes the partition from the minimum. Idle detection limits the freeze to about `IDLE_TIMEOUT_MS`, at the price of declaring late the old events a partition sends when it comes back. One very busy partition takes most of the processing time. If the processor cannot keep up, that partition lags and holds back the watermark for every tenant.

The mechanism I think is behind it:

- The global watermark is the minimum of the partition watermarks (each = max event time seen - 10 s). A partition with no events keeps its old watermark, so the minimum stays there.
- Windows fire and are evicted only when the watermark passes them, and the dedup index forgets ids only when the watermark passes their horizon. With a frozen watermark, both only grow.
- With detection on, the silent partition is dropped from the minimum after `IDLE_TIMEOUT_MS` (once it is caught up). The watermark jumps to the others' minimum and the windows of the frozen period all fire at once.
- When the partition returns with events from its silent period, the watermark has already passed them by more than the 2 min lateness, so most go to the side output.
- All partitions share one Node.js event loop. The hot partition has the most and the biggest batches, so it takes most of the busy time.

## Predictions (written before the run)

Numbers used below: event time runs 60x the wall clock (1 event-minute per wall second), 25 types, 1 tenant in the idle runs. In the idle runs partition 2 is silent from wall 30 s (event time 00:30) to 100 s (01:40) and then sends 3,000 backlog events spread over 00:30 .. 01:40. Finals while the watermark moves: 25 types x (one 1m + one 5m_s1m window ending per event-minute) = **about 50 finals/s**.

1. **Idle detection time.** `idle_detected_s` ≈ **30 s** for on30 and **5 s** for on5 (plus up to one 200 ms tick and the 1 s sampling), never for off.

2. **How long the watermark is stuck.** `stuck_s` ≈ **70 s** for off (the whole silence), **30 s** for on30, **5 s** for on5. `max_spread_s` = stuck time x 60: off ≈ **4,200 s** (70 event-minutes), on30 ≈ **1,800 s**, on5 ≈ **300 s** (each + up to about 60 s for the tick and the sampling).

3. **Open windows and state during the freeze.** Normally about one open 1m window per key (25) and five 5m windows per key (125). While frozen, every event-minute opens 25 new 1m and 25 new 5m windows that do not fire:

   | Variant | Event-minutes frozen | `max_open_1m` ≈ 25 x minutes | `max_state_entries` (1m + 5m + 1h) |
   |---|---|---|---|
   | off | 70 | ≈ 1,775 | ≈ 3,700 |
   | on30 | 30 | ≈ 775 | ≈ 1,700 |
   | on5 | 5 | ≈ 150 | ≈ 450 |

4. **Dedup ids.** The horizon is 1 h 2 min of event time = 62 s of wall clock. With detection on, the index holds about the last 62 s of events: 62 s x 1,000 to 1,500 events/s ≈ **60,000 to 90,000**. With off, nothing is forgotten from 00:29:50 until the resume: 30 s x 1,500 + 70 s x 1,000 + 3,000 backlog ≈ **118,000**. That is about 30 to 50 % more, not orders of magnitude, because here the horizon is only about as long as the run.

5. **Memory.** At roughly 150 to 200 bytes per dedup id and a few hundred bytes per window entry, off holds about 5 to 15 MB more heap than on5. I expect **the memory difference to be small (under 20 MB)** and possibly hidden by garbage-collection noise. The state growth shows clearly in counts, not in RSS.

6. **The burst after the freeze.** `max_finals_per_s` ≈ frozen event-minutes x 50: off ≈ **3,500**, on30 ≈ **1,500**, on5 ≈ **250 to 300** (barely above the steady 50/s once you add the normal second).

7. **The backlog when partition 2 comes back.**
   - **off**: the watermark is still at 00:29:50 when the backlog arrives, so every backlog event is on time: `late_after_idle = beyond_lateness = 0`, `backlog_accepted` = 3,000, and Path B = reference (`rb_cnt_*` = 0).
   - **on30 / on5**: the watermark is at about 01:39:50, and a 1m window is evicted if its end ≤ 01:37:50. So events before about 01:37 are rejected in 1m: 3,000 x 67 / 70 ≈ **2,870 to the side output**, about **130 accepted**. Only the first event after the silence is labelled `late_after_idle` (**1**); the rest are **`beyond_lateness` ≈ 2,870**.
   - Reference - Path B for on30 / on5: `rb_cnt_1m` ≈ **2,870** (in about 1,370 windows, the share of 67 minutes x 25 types that got at least one event); `rb_cnt_1h` ≈ 3,000 x 30 / 70 ≈ **1,290** (the [00:00, 01:00) hour is evicted, [01:00, 02:00) is open); `rb_cnt_5m` ≈ 5 x 3,000 x 63 / 70 + the partial ones ≈ **13,500 to 14,000**.
   - So the choice is: off = the backlog counted, but 70 s of no finals for everyone; on = finals within 5 to 30 s, but 96 % of the backlog only in the side output.

8. **Skew: shares.** hot80: the busiest partition gets the hot tenant plus about a third of the rest, **`top_share` ≈ 0.80 + 0.20 / 3 ≈ 0.87**. uniform: with 20 tenants hashed onto 3 partitions, the busiest partition usually has 7 or 8 tenants: **`top_share` ≈ 0.35 to 0.40**, varying between runs (each run's tenant names, and so their hashes, are new).

9. **Skew: busy time.** The busy share of the hot partition is a little **below** its event share, because the per-batch work that does not depend on the batch size is paid more often by the cold partitions' small batches: `top_busy_share` ≈ **0.75 to 0.85** at hot80. At uniform, busy shares ≈ event shares.

10. **Skew: does it saturate?** My guess for one processor instance is 15,000 to 30,000 events/s. So at both 2,000 and 8,000 events/s I predict **no sustained lag**: `max_lag_p*` under about 2,000 records (one or two fetches), `drain_s` under 3 s, `max_spread_s` under 30 s (half a second of lag = 30 event-seconds at 60x), and `cpu_pct` about **10 to 15 %** at 2,000/s and **30 to 55 %** at 8,000/s. hot80 uses the same or slightly less CPU than uniform at the same rate (bigger batches). If this guess is wrong and 8,000/s saturates the processor, the lag will grow on the hot partition (`top_max_lag` >> `other_max_lag`) and the global watermark will follow it. That would confirm the second half of the hypothesis, but it would also mean my capacity estimate was off by more than 2x.

What I expect NOT to change: correctness of the on-time events (the only reference - Path B difference in the idle runs is the refused backlog), the steady finals rate outside the freeze, and the processor's CPU between the idle variants.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | `services/processor/dist/main.js` (one instance, all 3 partitions) and `sink-clickhouse` (roles raw + agg), spawned by the bench through `tests/stream/src/pipeline.ts`; processor on port 8042, nothing CPU-pinned |
| Processor config  | out-of-orderness 10 s, lateness 2 min, `IDLE_ADVANCE=off`, `EARLY_EMIT=true` at 1 s, `TIMER_TICK_MS=200`, `LAG_POLL_MS=1000`, max batch 1,000; idle variants: `WATERMARK_IDLE_DETECTION=false` / `IDLE_TIMEOUT_MS=30000` / `5000` |
| Sysctls           | none changed |
| Route / generator | no HTTP: a paced Kafka producer in the bench. Idle: 1,500 events/s over 3 explicit partitions, partition 2 silent 30 .. 100 s, then a 3,000-event backlog. Skew: 2,000 or 8,000 events/s keyed by tenant (20 tenants), uniform or one tenant at 80 % |
| Event time        | 60x the wall clock, 25 types, up to 2 s of disorder |
| Matrix            | per repeat 3 idle (120 s) + 4 skew (60 s) runs, 3 repeats = 21 runs, about 44 min |
| Storage           | the e2e test databases (ClickHouse `eventpulse_test`, Postgres from `services/sink-clickhouse/.env.test`) |
| Dashboard         | [W4 - Idle and skewed partitions.json](../../../../infra/observability/dashboards/stage-4/W4%20-%20Idle%20and%20skewed%20partitions.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, the port and the memory, builds the services, applies the test migrations and writes `env.txt`.
2. Each run builds its own pipeline, streams, and samples the processor once per second into `samples.tsv`. After the stream it waits until the processor merged everything (`drain_s`), flushes, and records the summary.
3. Idle runs: the freeze (`stuck_s`, `max_spread_s`), the state and memory peaks, the burst of finals, the backlog's fate (side output by reason) and reference vs Path B per window spec.
4. Skew runs: the share of events and of busy time of each partition, the largest lag per partition, the drain time and the processor's CPU.
5. I will quote medians of the 3 repeats per cell. Uniform skew runs are compared with their own measured shares, since tenant hashing differs per run.
6. Criteria for discarding a run, decided now:
   - status not `OK`.
   - `events_per_s` more than 5 % below the configured rate (the producer, not the processor, was the limit).
   - any state-limit rejection or dead letter.
   - side output in an idle run before `resume_epoch`, or in a skew run (the on-time stream itself was late).
   - host CPU above about 70 % during a skew run at 8,000/s: then lag would measure the host.
   - in an idle run with detection on, `idle_detected_s` empty (partition 2 was never flagged idle): the run did not test detection.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
