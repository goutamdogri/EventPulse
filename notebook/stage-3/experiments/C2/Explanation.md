# C2 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know whether the order and the lateness of events change what EventPulse stores, and which computations on the stored data become wrong when events arrive out of order or late. S3-F8 and guarantee G5 claim that late and out-of-order events are stored correctly with both `occurred_at` and `received_at`. In Stage 4 I will build event-time windows and watermarks, and I need to know what goes wrong without them. Once I know which naive queries break, and by how much for 1 min, 1 h and 24 h of lateness, I can say why Stage 4 needs event-time windows, and what allowed lateness a watermark would need for this kind of traffic.

## Hypothesis

Storage is order-insensitive: any arrival order of the same events ends with the same rows. The sink's only write is "insert if the key `(tenant_id, event_id)` is not there", which never reads or changes another row and never compares times, so the final state is a function of the set of events, not of their order. `occurred_at` and `received_at` travel in the record and are stored as they are, so a 24 h late event is stored like any other.

Computations that use arrival order (`received_at`, or "the last row that arrived") will be wrong, because arrival order is no longer event-time order. Some of them will be wrong because of lateness alone, even when arrival order is perfect.

## Predictions (written before the run)

Numbers per variant per repeat. D = 100,000 events: 90,000 on-time, 3,334 late by 1 min, 3,333 by 1 h, 3,333 by 24 h. The on-time events cover the W = 100 s before the pass. The pass sends 1000 events/s. "δ" below is the 1 to 3 s between BASE_MS and the first request (runner.sh preflight and k6 start-up).

1. **Storage equals D in every variant.**
   - `rows` = 100,000, and `missing` = `extra` = `bad_occurred_at` = `bad_payload` = 0, with `equal` = yes, in all 9 variants.
   - All 9 have the same fingerprint (1 distinct value in the final check of `run.sh`).
   - Because every event-time query reads only stored columns, this also means every event-time query (per-minute counts by `occurred_at`, newest value per key by `occurred_at`) gives the same answer in every variant.
2. **Counters, per variant:**
   - accepted (`idem_new`) = `acked` = `kafka_added` = `inserted` = 100,000.
   - `dups` = `conflicts` = `rejected` = `ahead` = 0.
   - The oldest event is 86,400 + 100 + δ + 100 s old, about 86,600 s. That is about 1 day, far inside the 365-day bound, so the skew bounds reject nothing.
3. **Lateness per class (`lateness.tsv`, p50).**
   - **shuffled:**
     - An on-time event's lateness is (W - x) + (arrival slot)/1000 + δ, where x is its offset in the window. With a random order both parts are uniform on 0..100 s, so the sum is triangular on 0..200 s: p50 ≈ 100 s + δ.
     - p99 ≈ 200 - 100 x sqrt(2 x 0.01) = 186 s.
     - 1 min class: p50 ≈ 160 s. 1 h class: p50 ≈ 3,700 s. 24 h class: p50 ≈ 86,500 s.
   - **ordered:**
     - The 6,666 events of the 1 h and 24 h classes go first (6.7 s). After them, the on-time events arrive in the order they happened, so lateness is roughly constant: 100 - 0.1x + 6.7 + (the 1 min events before it) + δ, which comes to about 100 to 110 s. p50 ≈ 105 s + δ, with a narrow spread (p99 - p50 under 5 s).
     - 1 min class: p50 ≈ 120 s. 1 h class: p50 ≈ 3,655 s. 24 h class: p50 ≈ 86,450 s.
   - **held:**
     - On-time events arrive over 90 s instead of 100, so p50 ≈ 95 s + δ.
     - The late events arrive after pass a (92 s), the drain (a few s), the 60 s hold and the start of pass b (about 3 s), around 160 s after BASE_MS plus up to 10 s inside pass b.
     - So 1 min class: p50 ≈ 160 + 5 + 50 + 60 ≈ 275 s, about 115 s more than in shuffled. 1 h: p50 ≈ 3,815 s. 24 h: p50 ≈ 86,615 s.
   - Pipeline delay (`stored_at - received_at`) p99 is the same for every class and every variant, within about ±30 %. The pipeline never looks at `occurred_at`.
4. **Naive query 1: per-minute counts by `received_at` (`misbucketed`).**
   - An event lands in the wrong minute whenever its lateness is ≥ 60 s, and with probability L/60 when its lateness L is under 60 s.
   - ordered: every lateness is ≥ 100 s, so `misbucketed` = 100,000 (all of D).
   - shuffled: with the triangular distribution, P(L < 60 s) = 0.6² / 2 = 0.18, and the share of those that still cross a minute boundary is ∫₀⁶⁰ (L/60)(L/10⁴) dL = 0.12. So on-time: 1 - 0.18 + 0.12 = 0.94; late: 1. Total ≈ 0.9 x 0.94 x 100,000 + 10,000 ≈ 94,600 (a bit more with δ).
   - held: about the same as shuffled, ≈ 94,000.
   - So this query is wrong for about 94 to 100 % of D in **every** variant, including ordered. It is broken by lateness, not by order.
5. **Naive query 2: watermark = newest `occurred_at` seen so far, minus allowed lateness A.**
   - ordered: arrival follows event time, so with A ≥ 1 s nothing is dropped: `wm_drop_1s` = `wm_drop_1m` = `wm_drop_1h` = 0. With A = 0 a small number are dropped because of a few ms of jitter between concurrent VUs. I guess under 5 % (the least certain number here).
   - shuffled:
     - A = 0: almost everything is dropped. Only events that are the newest so far survive, about ln(100,000) ≈ 12 of them, so ≈ 99,990.
     - A = 1 s: ≈ 99,100 (only events within 1 s of the newest survive, about 900 on-time events, once the newest has been seen).
     - A = 1 min: on-time events more than 60 s behind the newest (x < 40 s, 40 % of 90,000 = 36,000) plus all 10,000 late ones = ≈ 46,000.
     - A = 1 h: only the 1 h and 24 h classes = 6,666.
   - held: the same as shuffled: ≈ 99,990 / 99,100 / 46,000 / 6,666. The watermark measures how far behind in event time an event is, not how long it waited. The 60 s hold makes the late events arrive later in real time, but they are behind by the same amount of event time.
6. **Naive query 3: "last arrival wins" per key (997 keys, about 100 events each).**
   - ordered: `keys_wrong` = 0. The last two events of a key are 997 indexes, about 1 s, apart, which is far more than the jitter.
   - shuffled: the last arrival is the newest event with probability about 1/100, so `keys_wrong` ≈ 997 x 0.99 ≈ 987.
   - held: every key has about 10 late events, and they all arrive in pass b, after every on-time event. So the last arrival is always a late (old) event: `keys_wrong` = 997 of 997.
7. **Cost does not depend on order.**
   - k6 p50/p99 per variant within about ±30 % of each other.
   - Sink DB write p99 maybe a little higher in shuffled: rows land all over the `(tenant_id, occurred_at)` index instead of at its right end. But at 100,000 rows the index fits in memory, so I expect under 30 % difference.
8. **The lateness histogram (panel 2.2) is the same in ordered and shuffled:** about 6.7 % of events later than 1 h and 3.3 % later than 1 day. Lateness belongs to the events, not to the order. In held the shares are 0 during pass a and 100 % (later than 1 min) during pass b.

What I expect NOT to change between variants: the stored rows (fingerprint), the counters, the pipeline delay, the API and sink cost, and the watermark drops between shuffled and held.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | ingest-api `node --env-file=.env dist/main.js` pinned to CPUs 0,6: acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=true`, skew bounds 300 s ahead / 365 days behind. 3 consumer-sinks pinned to 1, 7, 1 with `SINK_DEDUP=true` (ON CONFLICT into `events`), 500-row chunks, no artificial delay. Kafka 3 brokers on 2,8,3,9, 6 partitions, RF 3. Postgres, Redis and monitoring on 5,11. |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, one tenant (`c2-t1`). k6 `constant-arrival-rate` 1000 req/s through `loadtests/k6/runner.sh`, pinned to 4,10. Dataset D built from the event index (see `script.js`): 100,000 events, 10 % late by 1 min / 1 h / 24 h in `occurred_at`, payload `{n, key: i % 997, v}`. |
| Matrix            | 3 variants (ordered, shuffled, held with a real 60 s hold) x 3 repeats, variant order rotated per repeat, shuffle seed = repeat. 12 k6 passes, about 23 min. Fresh RUN_ID per variant, fresh topic and group per repeat. No probe runs. |
| Dashboard         | [C2 - Out-of-order and late events.json](../../../../infra/observability/dashboards/stage-3/C2%20-%20Out-of-order%20and%20late%20events.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. For each repeat, `run.sh` creates a fresh topic, starts the API and the 3 sinks in a new group, and runs the 3 variants in the rotated order.
2. For each variant it takes BASE_MS, runs the k6 pass (or the two passes and the hold of `held`), and waits until the group's lag is 0 on all partitions.
3. Then it runs `sql/verdict.sql` (stored rows vs D rebuilt in SQL, row by row, plus the three naive queries) and `sql/lateness.sql` (lateness and pipeline delay per class) on the rows of that RUN_ID, reads the counter deltas, and writes `verdict.tsv` and `lateness.tsv`.
4. Headline numbers:
   - storage equality: `equal` and the number of distinct fingerprints over all 9 variants;
   - naive-query errors: `misbucketed`, `wm_drop_*`, `keys_wrong`, given as median and range over the 3 repeats per variant;
   - lateness: `lateness.tsv`.
   Latency and cost come from `summary.tsv` and the dashboard, read over each variant's `<variant>-all` window in `runs.tsv`.
5. A variant is invalid, and is reported but not used, if any of these holds (decided now):
   - k6 sent fewer than 100,000 events in total (`sent`), or dropped iterations > 0
   - any response other than 202. A 422 from the skew bounds would be a finding about the bounds, so it is reported on its own, but the variant still does not count for the equality check.
   - the lag did not reach 0 within 300 s
   - a consumer rebalance happened during a pass
   - `verdict.sql` failed
6. A variant is also flagged, but kept, if the k6 CPUs were busier than about 70 %. Its latency is then not quoted, but its storage and naive-query numbers still count, because they do not depend on timing precision.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
