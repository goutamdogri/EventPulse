# C13 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what a client with a broken clock does to my data: which values end up stored, and how they bend the time-based questions I will ask of that data later (last hour, newest event, per-day charts, partitions and retention in ClickHouse). S3-F8 added skew bounds at the API (300 s ahead, 365 days behind); this experiment checks that they stop exactly the classes they should, and shows what the same data looks like without them. Once I know this I can explain why the bounds are where they are, why they are asymmetric, and why `received_at`, not `occurred_at`, is the column for operational queries, partitioning and TTL.

## Hypothesis

Without bounds, every timestamp is stored exactly as the client sent it, and a small number of absurd values (1970, 2000, 2099, a year off) is enough to distort every query that uses `occurred_at` as a time axis: `max(occurred_at)` jumps to 2099, an open-ended "last hour" filter counts events from the future, a monthly partitioning by `occurred_at` creates one partition per wrong month, and a TTL on `occurred_at` deletes the 1970 rows as soon as they are written. The lateness histogram does not show any of it, because it clamps future events to 0 and puts everything older than 30 days in one `+Inf` bucket. With the bounds on, only the plausible part reaches storage (up to 300 s ahead and up to 365 days behind), and what is left still distorts the same queries, but by at most a year in the past and 5 minutes in the future. The mechanism is that nothing after the API looks at the clock: the sink stores whatever the record says, so the API is the only place where a policy can act.

## Predictions (written before the run)

Numbers per variant, dataset of 60,000 events: 52,800 on time and 12 skew classes of 600 (60,000 / 100). The pass lasts 60 s; the SQL runs about 10 to 20 s after the pass ends (drain), so at query time "now" is about 70 to 80 s after the first event.

1. **The policy is exact (bounded).** 4 classes too old (1970, 2000, 2 years, 366 days) and 4 in the future (310 s, 1 day, 1 year, 2099) are rejected: `rej_too_old` = 4 x 600 = 2,400, `rej_future` = 2,400, 4,800 rejected = 8 % of 60,000. Stored = 60,000 - 4,800 = 55,200. `c13_unexpected` = 0. On the dashboard: 2,400 / 60 s = about 40/s per reason, 80/s rejected in total, 920/s accepted.
2. **Without a policy everything is stored (unbounded).** 0 rejected, 60,000 stored, `c13_unexpected` = 0. No error in the sink: Avro `timestamp-millis` holds 1970 (0 ms) and 2099 (about 4.07 x 10^12 ms), and I checked that the decode path has no "0 means missing" check.
3. **Stored values are exact in both variants.** `bad_occurred_at` = 0 for every class: the pipeline never shifts, rounds or clamps the client value. Per class, `lateness_min_s` and `lateness_max_s` follow the offset: about -30 s for `fut_30s`, about -290 s for `fut_290s`, about 86,400 s for `past_1d`, and for `epoch0` the age of Unix time 0, about 1.78 x 10^9 s (56.4 years).
4. **Client clock ahead.** bounded: `fut_30s` + `fut_290s` = 1,200 (2 % of the requests, about 20/s). unbounded: those plus `fut_310s`, `fut_1d`, `fut_1y`, `y2099` = 6 x 600 = 3,600 (6 %, about 60/s).
5. **min / max / span.** bounded: `min_occ` about 364 days before the run, `max_occ` about 290 s after the last send, `span_days` about 364.0. unbounded: `min_occ` = 1970-01-01T00:00:00Z, `max_occ` = 2099-01-01T00:00:00Z, `span_days` = 129 years = 129 x 365 + 32 leap days (1972 to 2096, every 4 years, 2000 included) = 47,117 days.
6. **"Last hour" queries.** `hour_recv` = all stored rows (55,200 / 60,000): every row arrived in the last minutes. `hour_occ_naive` (no upper bound): bounded 52,800 + 600 + 600 = 54,000 (the two accepted future classes count as "recent"); unbounded 52,800 + 6 x 600 = 56,400. `hour_occ_capped` (with `<= now()`): about the same in both, 52,800 plus the part of `fut_30s` already in the past at query time. With now at about 75 s, `fut_30s` events sent after 45 s are still ahead: about 15/60 x 600 = 150 of them, so about 53,250 (± 150, it depends on the drain time).
7. **Events in the future at query time.** bounded: all of `fut_290s` (600, the earliest of them is due at 290 s, after the query) + about 150 of `fut_30s` = about 750. unbounded: about 750 + `fut_310s`, `fut_1d`, `fut_1y`, `y2099` = 750 + 2,400 = about 3,150.
8. **Partitions (modelled with the ClickHouse rule).** For a run in the middle of a month: bounded `days_occ` = 3 (today, yesterday, 364 days ago), `months_occ` = 2 (this month and the month 364 days ago). unbounded: `days_occ` = 10 (1970-01-01, 2000-01-01, 730 / 366 / 364 / 1 days ago, today, tomorrow, in 365 days, 2099-01-01), `months_occ` = 7 (1970-01, 2000-01, the month 730 days ago, the month 366 / 364 days ago, this month, the month in 365 days, 2099-01). Near a month or day edge one or two more. `months_recv` = 1 in both: partitioning by `received_at` is not affected at all.
9. **TTL of 90 days on `occurred_at`.** bounded: `ttl_dropped` = 600 (`past_364d`: accepted, then deleted at the next merge). unbounded: 5 x 600 = 3,000 (1970, 2000, 2 years, 366 and 364 days). So even with the bounds, a retention shorter than the past bound deletes accepted events right after they arrive.
10. **The lateness histogram hides the size of the skew.** API p99 = 2,592,000 s (30 days, the top finite bucket) in BOTH variants: bounded has 600 / 55,200 = 1.09 % of accepted events older than 30 days, just over 1 %; unbounded has 3,000 / 60,000 = 5 %. So p99 does not separate "364 days" from "56 years". `late_over_30d` = 600 and 3,000. The p50 stays in the lowest buckets (on-time events are 0 to 2 s old), about 1 s. The sink histogram shows the same.
11. **What should NOT change.** k6 latency p99 within noise between variants (a 422 returns before Redis and Kafka, so bounded may have a slightly lower p50). Dropped iterations 0, no 503, no duplicates, no rebalance inside a pass, CPU per group about the same.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | ingest-api `node --env-file=.env dist/main.js` pinned to CPUs 0,6, restarted per variant: acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=true`, Avro. bounded: `OCCURRED_AT_MAX_FUTURE_S=300`, `OCCURRED_AT_MAX_PAST_DAYS=365`; unbounded: 4,000,000,000 s and 100,000 days. 3 consumer-sinks pinned to 1, 7, 1 with `SINK_DEDUP=true`, 500-row chunks. Kafka 3 brokers on 2,8,3,9, 6 partitions, RF 3. Postgres, Redis and monitoring on 5,11. |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, one tenant (`c13-t1`). k6 `constant-arrival-rate` 1000 req/s through `loadtests/k6/runner.sh`, pinned to 4,10. 60,000 events per pass, class = index % 100: 12 skew classes of 600 (1970, 2000, -730 d, -366 d, -364 d, -1 d, +30 s, +290 s, +310 s, +1 d, +365 d, 2099), 52,800 on time. |
| Matrix            | 2 variants (bounded, unbounded) x 3 repeats, order alternated per repeat. 6 k6 passes of 62 s, about 11 min. Fresh RUN_ID per variant, fresh topic and group per repeat. No probe runs. |
| Dashboard         | [C13 - Client clock skew.json](../../../../infra/observability/dashboards/stage-3/C13%20-%20Client%20clock%20skew.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Start the stack and build both services. `DRY_RUN=1 ./run.sh` to check the plan, then a small trial (`N_EVENTS=6000 RATE=500 REPEATS=1 RESULTS_NAME=c13-trial`) whose numbers are never quoted.
2. Full run: `./run.sh`. Per repeat: new topic and group, 3 sinks; per variant: API restarted with that variant's bounds, one k6 pass, wait for lag 0, `sql/classes.sql` (per class: expected vs stored, exactness, lateness, month) and `sql/queries.sql` (min/max, last hour, future rows, partitions, TTL), counter deltas.
3. The verdict per variant is `classes.tsv` (every class `ok = yes`, `bad_occurred_at = 0`) plus `unexpected = 0` in `verdict.tsv`. The distortion is read from the `queries.sql` columns and compared between variants. Grafana is used for the lateness histogram, the ahead counter and the validity checks.
4. Criteria for discarding a variant, decided now: k6 dropped iterations > 0; any 503; status not `ok` (drain timeout, SQL failure); duplicates > 0 or a rebalance during the pass; k6 CPU over 70 %; the host clock not NTP-synchronized in `env.txt` (the bounds compare against it). A discarded variant is re-run, not repaired.
5. The partition and TTL numbers are a model computed in Postgres with the ClickHouse rule; they are reported as such, not as a ClickHouse measurement.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
