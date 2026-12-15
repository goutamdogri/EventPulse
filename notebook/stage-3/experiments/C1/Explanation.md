# C1 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know whether sending the same 100,000 events three times really leaves storage unchanged, and which layer stops each copy: the API's Redis check, or the sink's `ON CONFLICT` on `(tenant_id, event_id)`. Stage 3 claims "effectively once" storage on top of at-least-once delivery, and replays (client retries, operator re-sends, consumer offset resets) are the most common way copies appear. Once I know where each kind of copy is stopped and what that costs, I can say whether the API check is only an optimisation and the sink is the real guarantee. That decides how much C4 (dedup window expiry) matters and how far a replay tool can be trusted.

## Hypothesis

Replaying the same 100,000 events three times leaves storage unchanged, and the duplicate counters go up by exactly 200,000 (two extra copies of each event). Which counter moves depends on how the copies come back:

- Through the API with idempotency on: the API finds the completed Redis key and answers from it, so nothing reaches Kafka. The +200,000 shows up at the API (`replayed`), and the sink sees nothing.
- By resetting the consumer offsets: the records are already in Kafka, so the API is not involved. The sink reads them again and `ON CONFLICT DO NOTHING` absorbs them as `reprocessed`.
- Through the API with idempotency off: the copies reach Kafka as new records with old keys, and the sink absorbs them as `redelivered`.

The mechanism behind all three is the same unique key. The API key is a fast shortcut with a time window. The primary key in Postgres has no window, so it is the one that guarantees storage.

## Predictions (written before the run)

All numbers are per repeat (N = 100,000 events). Each step is counted after the lag is 0.

1. **Storage never changes after the first pass.**
   - The rows of the run in `events` are 100,000 after step 1 and still 100,000 after each of steps 2 to 7.
   - `ep_sink_rows_inserted_total` grows by 100,000 in step 1 and by 0 in every later step.
2. **API replay (steps 2 and 3):**
   - `ep_idem_requests_total{result="replayed"}` grows by 100,000 per pass, so 2 x 100,000 = 200,000 for the two passes. `new` grows by 0.
   - `ep_kafka_messages_acked_total` and the topic's log-end offsets grow by 0.
   - All sink duplicate counters grow by 0, because nothing new reaches the sink.
   - k6 `c1_replayed` = 200,000, the same as the server's count.
3. **Offset reset (steps 4 and 5):**
   - `ep_sink_duplicates_total{cause="reprocessed"}` grows by 100,000 per reset, 200,000 for the two.
   - `ep_sink_reprocessed_messages_total` grows by the same 200,000.
   - `redelivered` and `unknown` stay at 0.
   - Kafka end offsets grow by 0, because a reset only moves the group's pointer.
4. **API replay with idempotency off (steps 6 and 7):**
   - `ep_idem_requests_total{result="disabled"}` grows by 200,000, and Kafka grows by 200,000 records (100,000 per pass).
   - `ep_sink_duplicates_total{cause="redelivered"}` grows by 200,000.
   - Rows still 100,000.
5. **No conflicting duplicates.** `ep_sink_conflicting_duplicates_total` = 0 and `payload_mismatch` = 0. The body of event i is the same in every pass, and the content hash leaves out `received_at`.
6. **Totals over one repeat:**
   - About 200,000 copies are stopped at the API and 400,000 at the sink (200,000 reprocessed + 200,000 redelivered).
   - So the PRD's "+200,000" holds separately for each way of replaying.
7. **API latency of a replay is lower than a first request.**
   - A new request does two Redis scripts (begin and complete, each roughly 0.3 to 0.5 ms on localhost) plus an acks=all produce. With `BATCH_MAX_WAIT_MS=5`, the produce waits for the batch window and the replication, so roughly 2 to 5 ms. The p50 of a new request should be about 3 to 6 ms.
   - A replay does one Redis script and no produce, so a p50 of about 1 ms or less.
   - I expect a replay p50 3 to 5 times lower than a first-pass p50. The no-idempotency passes skip Redis entirely but still produce, so their p50 should be close to the first pass, maybe 0.5 to 1 ms lower.
8. **Sink cost of a duplicate is about the same as a new row.**
   - `ON CONFLICT DO NOTHING` still probes the unique index for each row. It only skips the heap insert and the WAL for the row.
   - So the p99 of `ep_consumer_db_write_seconds` during the resets and the no-idempotency passes should be within about ±30 % of the first pass, and probably a bit lower.
9. **A reset re-reads faster than the first pass wrote.**
   - In a reset the sink is not limited by k6's 1000 req/s, only by how fast it can read and insert.
   - With 3 sinks, 6 partitions and 500-row chunks, I guess at least 5,000 rows/s. So the drain after a reset should take under 100,000 / 5,000 = 20 s, plus the rejoin of the group (a few seconds).
   - This number is the least certain of my predictions.
10. **Redis memory** grows during each first pass by roughly 100,000 keys x about 200 bytes (key plus stored response plus overhead) = about 20 MB. It stays flat during the replays.

What I expect NOT to change:
- The row count after step 1.
- The Kafka log during the API replays and the resets.
- `unknown` duplicates (0).
- Redis errors (0).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | ingest-api `node --env-file=.env dist/main.js` pinned to CPUs 0,6. acks=all, idempotent producer, key = event_id, `IDEM_TTL_S=3600`, `IDEM_ENABLED` true (steps 1 to 5) and false (steps 6 and 7). 3 consumer-sinks pinned to 1, 7, 1 with `SINK_DEDUP=true` (ON CONFLICT into `events`), 500-row chunks, no artificial delay. Kafka 3 brokers on 2,8,3,9. Postgres, Redis and monitoring on 5,11. |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, one tenant (`c1-t1`). k6 `constant-arrival-rate` 1000 req/s for 102 s, through `loadtests/k6/runner.sh`, pinned to 4,10. Event i: event_id `<RUN_ID>-0000-4000-8000-<i in hex>`, occurred_at = BASE_MS + i ms, payload `{n: i}`. |
| Matrix            | 3 repeats x 7 fixed steps (5 k6 passes of 100,000 events, 2 offset resets). Fresh topic, group and RUN_ID per repeat. About 37 min. No probe runs. |
| Dashboard         | [C1 - Triple replay.json](../../../../infra/observability/dashboards/stage-3/C1%20-%20Triple%20replay.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. For each repeat, `run.sh` creates a fresh topic, starts the API (idempotency on) and the 3 sinks in a new group, and runs the 7 steps in order: `first`, `api-replay` x 2, `offset-reset` x 2, `api-replay-noidem` x 2.
2. After every step it waits until the group's lag is 0 on all partitions. Then it reads the API and sink counters, the topic's log-end offsets and the rows of the run in Postgres, and writes one line to `steps.tsv`.
3. The headline numbers are the per-step deltas in `steps.tsv`, given as median and range over the 3 repeats. Latency comes from `summary.tsv` (k6 p50/p99 per pass) and the dashboard panels, each read over the window of its step in `runs.tsv`.
4. The steps run in a fixed order because each one replays what the earlier steps stored. Drift is handled by repeating the whole sequence 3 times, not by alternating.
5. A step is invalid, and is reported but not used for the counts, if any of these holds (decided now):
   - k6 sent fewer than 100,000 events (`sent` in `steps.tsv`), or dropped iterations > 0
   - any response other than 202
   - the lag did not reach 0 within 300 s
   - `ep_idem_redis_errors_total` grew during the step
   - a consumer rebalance happened during a k6 pass
6. A step is also flagged, but kept, if the k6 CPUs were busier than about 70 %. In that case its latency is not quoted, but its counts are still valid.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
