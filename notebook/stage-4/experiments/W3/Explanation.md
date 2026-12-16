# W3 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to see exactly what happens to events that arrive after their window has closed: which ones Path B still counts, which ones it refuses, what each kind costs, and how far Path A and Path B end up apart because of them. This matters now because Stage 4 serves the dashboard from Path B and keeps Path A as a cross-check, so I need to know which of their disagreements are expected (finality working as designed) and which would be a bug. Once I know the answer I can explain finality as a product decision (what "this number is final" promises and what it gives up), and put numbers on the cost of corrections: records re-emitted per accepted late event, and events left for a backfill per rejected one.

## Hypothesis

Events inside the allowed lateness update their (already fired) windows and cause re-emissions with a higher version. Events beyond it are not counted in those windows and go to the side output instead. Path A counts all of them, whenever they arrive, so for the windows the rejected events belong to, Path A and Path B disagree by exactly the rejected events. Path A and the SQL reference always agree.

The mechanism I think is behind it:

- With one partition, the watermark is `max occurred_at seen - 10 s`. An event `d` behind the stream therefore has lateness `d - 10 s`.
- Each window the event belongs to is decided on its own: open if `end > W`, fired but correctable if `end <= W < end + 2 min`, evicted if `end + 2 min <= W`. The side output gets the event once if any window rejected it.
- Path A's materialized views add every row of `events_raw` at insert time. They have no watermark, so nothing is ever refused.

## Predictions (written before the run)

Numbers used below: 300 late events per run, injected evenly between event time 01:15 and 01:50 (one every 2,102 s / 300 = 7.0 s of event time, so their phase inside a minute is spread evenly), rotating through 4 types. Out-of-orderness 10 s, lateness `L` = 120 s, so `W = t + d - 10 s` for a late event at `t` that is `d` behind. For a window of size `S` containing `t`, `end - t` lies in (0, S].

1. **Control (`0`) and 5 s.** No late events at all: lateness = 5 s - 10 s = -5 s, so every window is open. `late_accepted = late_side_output = side_output = late_update = 0`; Path A = Path B = reference in every spec (`ab_*`, `rb_*`, `ra_*` all 0). The 5 s run is indistinguishable from the control except for 300 more events counted.

2. **1 min: accepted, re-emitted, no disagreement.** `W = t + 50 s`.
   - 1m window: fired iff `end - t <= 50 s`, i.e. 50 / 60 = 5/6 of the events: **`acc_1m` ≈ 250**. Evicted would need `end - t <= 50 - 120 s`: impossible, so **`rej_1m` = 0**.
   - 5m_s1m: only its earliest-ending window can have fired, and that window ends at the same minute boundary as the 1m window: **`acc_5m` ≈ 250**, `rej_5m` = 0.
   - 1h: the late events are in [01:00, 02:00), whose end 02:00 is far after `W`: open, **`acc_1h` = `rej_1h` = 0**.
   - `late_accepted` ≈ 250 (the other 50 are on time in every window), `late_side_output = side_output = late_rows = 0`.
   - Re-emissions: each accepted event changes one 1m and one 5m window, and two late events of one type are about 0.47 s of wall clock apart (4 types x 117 ms), so they rarely share a collection: **`late_update` ≈ 2 x 250 = 500** (`reemit_1m` ≈ `reemit_5m` ≈ 250, `reemit_1h` = 0). Every late event accepted means about 2 more records on the aggregate topic.
   - **Path A = Path B = reference** in all specs.

3. **5 min: split decisions.** `W = t + 290 s`; a window is evicted if `end <= W - L = t + 170 s`.
   - 1m: `end - t <= 60 s`, always evicted: **`rej_1m` = 300**, `acc_1m` = 0.
   - 5m_s1m: the five windows end at `e0, e0 + 60, ..., e0 + 240` with `e0 - t` in (0, 60]. Evicted: `e0` and `e0 + 60` always, `e0 + 120` iff `e0 - t <= 50` (5/6). Fired but kept: `e0 + 120` (1/6), `e0 + 180` always, `e0 + 240` iff `e0 - t <= 50` (5/6). So every event is both rejected and accepted by this spec: **`rej_5m` = 300, `acc_5m` = 300**. On average 2.83 rejected and 2 accepted windows per event.
   - 1h: its window [01:00, 02:00) is still open: counted on time, `acc_1h = rej_1h = 0`.
   - Every event has a rejected window: **`late_side_output` = `side_output` = `late_rows` = 300**, `late_accepted` = 0 (an event with any rejected window is counted as side_output).
   - Re-emissions only from the accepted 5m windows: **`late_update` ≈ 2 x 300 = 600** (`reemit_5m` ≈ 600, `reemit_1m` = 0). So even a "refused" event costs corrections.
   - **Path A - Path B**: 1m: count difference **300**, in about 35 minutes x 4 types ≈ **140 windows**. 5m_s1m: count difference 300 x 2.83 ≈ **850**, in about (35 + 2) x 4 ≈ **150 windows**. 1h: **0**. The reference - Path B is the same; reference - Path A is 0.

4. **1 hour: everything refused.** `t` in [00:15, 00:50], `W = t + 3,590 s`, evicted if `end <= t + 3,470 s`.
   - 1m and all five 5m_s1m windows end within 300 s of `t`: rejected. 1h window [00:00, 01:00): `end - t` between 600 and 2,700 s, under 3,470 s, so rejected too.
   - **`rej_1m = rej_5m = rej_1h` = 300**, nothing accepted, `late_side_output = side_output = late_rows` = 300, **`late_update` = 0**.
   - **Path A - Path B**: 1m: **300** in ≈ 140 windows; 5m_s1m: 300 x 5 = **1,500** in ≈ (35 + 4) x 4 ≈ 156 windows; 1h: **300** in **4 windows** ([00:00, 01:00) for each type).
   - The lateness bucket in the processor is `<1h` (3,590 s), not `>=1h`.

5. **The side output is exact.** In every run `late_rows` (rows in `late_events FINAL`) equals `side_output` (one record per event, however many windows rejected it), and `side_output = late_side_output`.

6. **Path A never refuses.** `ra_win_* = 0` in every run, every delay: the reference and Path A both count every row of `events_raw`.

7. **Cost in records.** Compared with the control, `agg_records` grows by about `late_update` (500 at 1 min, 600 at 5 min, 0 at 1 h, 0 at 5 s), and `early` / `final` stay the same (late events only touch windows that already exist, so no new window and no new final).

What I expect NOT to change: the on-time results (every window no late event touches is equal in all three sources), the processor's CPU and state size (300 events are 0.25 % of the input), and the consumer lag (near zero throughout).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | `services/processor/dist/main.js` and two `sink-clickhouse` processes (roles `raw,agg` and `late`), spawned by the bench through `tests/stream/src/pipeline.ts`; processor on port 8042, nothing CPU-pinned |
| Processor config  | `OUT_OF_ORDERNESS_MS=10000`, `ALLOWED_LATENESS_MS=120000` (defaults), windows 1m / 1h / 5m sliding by 1m, `EARLY_EMIT=true` at 1 s, `TIMER_TICK_MS=200`, dedup on |
| Sysctls           | none changed |
| Route / generator | no HTTP: a paced Kafka producer in the bench, 1,000 on-time events/s for 120 s (120,000 events, event time 00:00 to 02:00, up to 5 s of disorder), plus 300 late events at one delay, each placed right after the on-time event at its position |
| Matrix            | delays 0 / 5 s / 1 min / 5 min / 1 h x 3 repeats = 15 runs of about 155 s, about 38 min, order rotated per repeat |
| Storage           | the e2e test databases: ClickHouse `eventpulse_test` (events_raw + Path A, agg_*, late_events), Postgres from `services/sink-clickhouse/.env.test` |
| Dashboard         | [W3 - Late events.json](../../../../infra/observability/dashboards/stage-4/W3%20-%20Late%20events.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, the port and the memory, builds the services, applies the test migrations and writes `env.txt`.
2. Each run builds its own pipeline (new topics, tenant, groups and processor id), streams, injects the late events, waits until the processor merged everything, flushes (end of input), and waits for both sinks to drain.
3. It then reads the processor's counters (late decisions, side output, emits by kind) and compares Path A, Path B and the reference per window spec with the queries of `packages/agg-queries`, after the flush, so every window is closed.
4. I will quote the median of the 3 repeats per delay and keep every run in `summary.tsv`. The classification is deterministic within one partition, so I expect the repeats to be almost identical. A spread of more than a few events would itself need explaining.
5. Criteria for discarding a run, decided now:
   - status not `OK`.
   - consumer lag above about 1,000 records during the injection window (the processor fell behind, so the watermark no longer sits where the producer placed the late events).
   - any state-limit rejection, dead letter or duplicate skipped (dashboard row 4): those change counts for reasons that are not lateness.
   - side output with a reason other than `beyond_lateness`.
   - The control run must have `late_accepted = side_output = 0` and all differences 0. If it does not, the on-time stream itself is late or the paths disagree without late events, and that repeat's comparisons are not valid.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
