# W11 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The Stage 4 design says: epoch milliseconds in UTC everywhere, window boundaries in UTC only, local time is a presentation concern. The API rejects times without a zone and normalizes offsets to UTC. I want to check, with events at the places where time zones cause trouble (UTC and local midnights, a month and a year end, the EU and US DST switches, half-hour offsets):
- that Path B and Path A put every event in the window its instant says, whatever offset it was written with;
- what the two shortcuts the design avoids would do on the same events: parsing without the offset, and building local daily totals from UTC 1h windows;
- that the API's parser accepts and rejects the right strings.

With the results I can decide whether the dashboard can offer "per local day" views from the existing UTC windows, and for which zones that needs finer windows. I can also say whether the UTC-only rule needs anything more, such as checks on the time zone database version.

## Hypothesis

- **UTC windowing is exact.** The same instant written in 7 zones lands in one window; boundary events at -1 ms / 0 / +1 ms fall on the right side of half-open windows; DST switches change nothing in UTC. Path B, Path A and the reference agree.
- **Naive parsing is wrong for every event not written in UTC.** Dropping the offset moves each such event by the offset, into another hour and often another day.
- **Local days built from UTC hours are right for whole-hour zones and wrong for half-hour zones.** For Berlin and New York a local day is exactly 23, 24 or 25 UTC hours. For India and Nepal the first and last UTC hour of the local day are split.

## Predictions (written before the run)

### Numbers used below

| Item | Value |
|---|---|
| Boundary events | 9 cases x 5 instants x 7 ways of writing = 315; 30 per case not written in `Z` |
| Sweep events | 6 local days x 336 (every 10 min for 56 h) = 2,016; 144 in a 24 h local day, 138 in a 23 h day, 150 in a 25 h day |
| Total | 2,331 events per repeat |

These numbers were computed from the event generator itself, with the same Intl time zone rules the bench uses (before any pipeline run).

### 1. Windows

- `raw_final` = 2,331.
- `b_mismatch_1m` = `b_mismatch_1h` = `b_mismatch_5m` = 0, and the same for Path A.
- `diffs_ref_b` = `diffs_ref_a` = 0.
- `side_output` = 0 (event-time order, nothing late).
- For each boundary case the 7 writings of one instant are counted in one 1m window. The `-1 ms` events fall in the window before the boundary and the `0` and `+1 ms` events in the window that starts at the boundary, so in 1m windows each boundary puts 7 events in the window before it and 14 in the window that starts at it.

### 2. Naive parsing (`naive.tsv`)

Every event not written in `Z` lands in another 1h window, because every offset in the set is at least 5 h 30 min away from zero:

| Case | events | wrong_1h | wrong_utc_day |
|---|---|---|---|
| each boundary case | 35 | 30 | 10 to 15 |
| each sweep | 336 | 336 | 18 (Berlin), 54 (New York), 66 (India), 68 (Nepal) |
| total | 2,331 | **2,286** | **388** |

So a parser that ignores offsets misplaces 98 % of these events by hour, and 17 % by day.

### 3. Local daily rollups (`localday.tsv`)

| Sweep | true_events | from_1h_windows | misattributed | utc_hours_in_day | local_hour_labels | labels_two_utc_hours |
|---|---|---|---|---|---|---|
| Berlin 2026-03-29 | 138 | 138 | 0 | 23 | 23 | 0 |
| Berlin 2026-10-25 | 150 | 150 | 0 | 25 | 24 | 1 |
| New York 2026-03-08 | 138 | 138 | 0 | 23 | 23 | 0 |
| New York 2026-11-01 | 150 | 150 | 0 | 25 | 24 | 1 |
| India 2026-11-27 | 144 | 144 | **6** | 24 | 24 | 0 |
| Nepal 2026-11-27 | 144 | 144 | **8** | 24 | 24 | 0 |

- For India and Nepal the total built from 1h windows is right only by luck: the UTC hour that starts at 23:30 (India) or 23:45 (Nepal) local time moves events at both ends of the day. The same number leaves and arrives, so `diff` = 0 but 6 and 8 events are in the wrong day.
- `ch_local_mismatch` = 0: ClickHouse's `toDate(occurred_at, tz)` agrees with Node's Intl for all six days.

### 4. The API parser (`ingest.tsv`)

6 of 17 strings rejected, as expected (`ingest_unexpected` = 0): no zone, a space instead of `T`, `+0530`, `+24:00`, `2026-02-29`, `24:00`. Accepted and normalized:
- `-00:00` gives `...Z`.
- `2026-12-31T23:59:59.9999Z` gives `2026-12-31T23:59:59.999Z` (truncated, stays in 2026).
- The non-existent Berlin `02:30+01:00` on 2026-03-29 gives `01:30Z`.
- The repeated hour gives `00:30Z` (`+02:00`) and `01:30Z` (`+01:00`), an hour apart.

### What I expect NOT to change

- Every number above is identical in all 3 repeats (the events are the same; only their ids and the pipeline differ).
- Late events, side output, decode errors, dead letters, duplicates: 0.

## Setup (planned)

| Item | Value |
| ---- | ----- |
| Pipeline | a full Stage 4 pipeline per repeat on throw-away topics (3 partitions): golden producer, processor (:8042), sink raw + agg roles, the test databases |
| Events | 2,331: 315 boundary events (9 boundaries, 5 instants, 7 writings) and 2,016 sweep events (6 local days, every 10 min), normalized by the API's `normalizeOccurredAt`, produced in event-time order |
| Zones | Europe/Berlin, America/New_York, Asia/Kolkata (+05:30), Asia/Kathmandu (+05:45), Pacific/Kiritimati (+14:00), and fixed offsets -12:00, -08:00 |
| Sysctls | none changed |
| Matrix | 3 repeats, about 4 min |
| Dashboard | [W11 - Time pitfalls.json](../../../../infra/observability/dashboards/stage-4/W11%20-%20Time%20pitfalls.json) |
| Versions | filled in after the run from env.txt (Node ICU and tz data, ClickHouse tz data) |

## Method (planned)

1. `run.sh` checks the containers, the port and the test env file, writes `env.txt`, builds and migrates.
2. The bench builds the events and checks that each string normalizes back to its instant; writes `events.tsv`, `ingest.tsv` and `naive.tsv` once.
3. Per repeat: fresh pipeline, produce, settle (flush every window), then the window checks against the expected counts, the reference diffs, and the local-day checks (Path B 1h windows and ClickHouse local dates).
4. I will quote the counts directly (they are exact); a repeat that differs from the others is a fault to explain, not noise to average.
5. Criteria for discarding a run, decided now:
   - status `ERROR`.
   - `raw_final` not 2,331 (an event lost or duplicated before the windowing).
   - side output, decode errors or dead letters above 0.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
