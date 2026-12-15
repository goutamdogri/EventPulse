# C4 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what really happens to a copy of an event that arrives after the API's Redis key has expired: which layer stops it, and how much work it causes on the way there. Stage 3 sells "effectively once" storage with two dedup layers, but only one of them (the sink's primary key) has no time limit, and ADR 0004 picked a 1 h window mainly from a memory budget. Once I have seen a late copy go through the API, Kafka and the sink, I can say how the window should be sized against real retry and replay horizons, and I can show with numbers why the sink is the authoritative layer and why anything that counts before it (a Stage 4 stream processor) needs its own dedup.

## Hypothesis

After the Redis TTL has passed, a replayed key is accepted by the API again as if it were new. It is produced to Kafka a second time, the sink still prevents a second row (`ON CONFLICT DO NOTHING`), but every component in between sees the copy, so a counter placed before the sink would count the event twice.

The mechanism: the API's key is written with `EX IDEM_TTL_S` when the event is acknowledged, and nothing extends it. When the TTL runs out, `SET NX` succeeds again, so the API cannot tell a late copy from a new event. The sink's key `(tenant_id, event_id)` is a primary key in Postgres and never expires, so the sink still can. A late copy also writes a fresh Redis key, so the window is re-armed from that moment.

## Predictions (written before the run)

All numbers are per repeat (N = 100,000 events, 1000 req/s, `IDEM_TTL_S` = 300 s). Each step is counted after the lag is 0. "T" is the start of the first pass.

1. **First pass (`first`).**
   - `ep_idem_requests_total{result="new"}` +100,000, Kafka +100,000 records, rows of the run = 100,000.
   - Keys of the run in Redis (SCAN) = 100,000.
   - Redis `used_memory` grows by about 100,000 x 276 B (ADR 0004) = 27.6 MB, say 25 to 35 MB.
2. **In-window replay (`replay-in-window`, starts at about T + 125 s, every copy about 125 s old, well inside 300 s).**
   - `replayed` +100,000 and k6 `c4_replayed` = 100,000. `new` +0.
   - Kafka +0 records and +0 bytes, `consumed` +0, all sink counters +0.
   - Keys of the run still 100,000 (a replay does not add or refresh keys).
3. **Expiry (`wait-expiry`, sleeps until T + 330 s).**
   - The keys of the first pass die between about T + 300 s and T + 402 s (each one 300 s after its own ack, spread over the 102 s of the first pass). At T + 330 s about 30 % of them are already gone; the rest expire during the replay-expired pass, but always before their own copy arrives: event i is replayed at about T + 330 + i/1000 s and its key expired at about T + 300 + i/1000 s, so each copy is about 30 s late.
   - At the end of the wait, the SCAN count of the run is about 70,000 (the keys of events sent in the last ~70 s of the first pass are not expired yet). It falls to 0 by about T + 402 s. I am not sure about the exact value, because it depends on the moment of the SCAN; the important number is the API's `new` in the next pass.
   - `redis_expired_keys_total` grows at about 1000/s from T + 300 s for about 102 s (the same shape as the first pass, shifted by the TTL), if the active expiry cycle keeps up. I expect it to keep up, because 1000 keys/s is small for a cycle that runs 10 times a second.
4. **Expired replay (`replay-expired`).**
   - `new` +100,000, `replayed` +0, k6 `c4_replayed` = 0. Every response is still a plain 202.
   - Kafka +100,000 records, so the topic holds 200,000 records for 100,000 stored events.
   - `kafka_bytes` added is the same as in the first pass, within ±5 % (identical records, same batching), i.e. the full storage cost a second time on all 3 replicas.
   - `consumed` +100,000; `ep_sink_rows_attempted_total` +100,000; `inserted` +0; `ep_sink_duplicates_total{cause="redelivered"}` +100,000; `reprocessed` +0; `conflicts` 0.
   - Rows of the run still 100,000.
   - Keys of the run = 100,000 again (fresh keys, new TTL).
5. **Rearmed replay (`replay-rearmed`, starts about 125 s after the expired pass).**
   - `replayed` +100,000, Kafka +0. The late copies of step 4 re-armed the window.
6. **The double count before the sink.** Over a repeat, `consumed` = 200,000 and the topic has 200,000 records, while rows = 100,000. A counter in front of the sink would report 2 x the real number of events (+100 %). The sink reports 0 extra rows.
7. **Client latency (the cost on the client's side).**
   - `replay-in-window` and `replay-rearmed` p50 at least 2 times lower than `first`: one Redis script (~0.06 ms in ADR 0004, more over the network stack of a busy API) and no produce, against two Redis scripts plus an acks=all produce with a 5 ms batch window.
   - `replay-expired` p50 within ±20 % of `first`: it takes exactly the same path.
8. **Sink cost of a late copy.**
   - The drain time after `replay-expired` is within ±50 % of the drain after `first` (both only have to keep up with 1000 records/s, so both should be a few seconds).
   - `ep_consumer_db_write_seconds` p99 during `replay-expired` within ±30 % of `first`: `ON CONFLICT` still probes the unique index for every row; it only skips the heap write.
   - Postgres commits/s during `replay-expired` about the same as during `first` (one transaction per chunk, whether rows are new or not).
9. **Summary of where each copy is stopped (per repeat):** 200,000 copies stopped at the API (steps 2 and 5), 100,000 stopped at the sink (step 4), 0 stored.

What I expect NOT to change:
- Rows after step 1.
- `inserted` after step 1.
- `reprocessed`, `unknown`, `conflicts`, `in_progress`, `fail_open`, Redis errors and evictions (all 0).
- Response codes (always 202).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | ingest-api `node --env-file=.env dist/main.js` pinned to CPUs 0,6. acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=true`, `IDEM_TTL_S=300`, `IDEM_INFLIGHT_TTL_S=30` (default). 3 consumer-sinks pinned to 1, 7, 1 with `SINK_DEDUP=true` (ON CONFLICT into `events`), 500-row chunks, no artificial delay. Kafka 3 brokers on 2,8,3,9. Postgres, Redis (`noeviction`, 1 GB) and monitoring on 5,11. |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, one tenant (`c4-t1`). k6 `constant-arrival-rate` 1000 req/s for 102 s, through `loadtests/k6/runner.sh`, pinned to 4,10. Event i: event_id `<RUN_ID>-0000-4000-8000-<i in hex>`, occurred_at = BASE_MS + i ms, payload `{n: i}`. |
| Matrix            | 3 repeats x 5 fixed steps: `first`, `replay-in-window` (~T + 125 s), `wait-expiry` (until T + 330 s), `replay-expired`, `replay-rearmed`. 12 k6 passes of 100,000 events, 3 timed waits. Fresh topic, group and RUN_ID per repeat. About 31 min. No probe runs. |
| Dashboard         | [C4 - Dedup window expiry.json](../../../../infra/observability/dashboards/stage-3/C4%20-%20Dedup%20window%20expiry.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. For each repeat, `run.sh` creates a fresh topic, starts the API (idempotency on, 300 s window) and the 3 sinks in a new group, and runs the 5 steps in order. The processes run for the whole repeat, so no restart or rebalance happens between the passes.
2. The time between passes is what decides "inside" or "outside" the window. `run.sh` checks that each in-window pass starts at least 30 s before the keys it replays expire (otherwise the step is marked `WINDOW_MISSED`), and does not start the expired pass before T + 300 + 30 s.
3. After every step it waits until the group's lag is 0 on all partitions. Then it reads the API and sink counters, the topic's log-end offsets and bytes, the keys of the run in Redis (SCAN) and the rows of the run in Postgres, and writes one line to `steps.tsv`.
4. The headline numbers are the per-step deltas in `steps.tsv`, given as median and range over the 3 repeats. Latency comes from `summary.tsv` (k6 p50/p99 per pass) and the dashboard panels, each read over the window of its step in `runs.tsv`.
5. The steps run in a fixed order because each one depends on the age of the keys written by an earlier one. Drift is handled by repeating the whole sequence 3 times, not by alternating.
6. A step is invalid, and is reported but not used for the counts, if any of these holds (decided now):
   - k6 sent fewer than 100,000 events (`sent` in `steps.tsv`), or dropped iterations > 0
   - any response other than 202
   - the lag did not reach 0 within 300 s
   - status `WINDOW_MISSED`
   - `ep_idem_redis_errors_total`, `redis_evicted_keys_total`, `idem_fail_open` or `idem_in_progress` grew during the step
   - `dup_reprocessed` grew during the step (a rebalance or restart mixed another kind of copy into the counts)
7. A step is also flagged, but kept, if the k6 CPUs were busier than about 70 %. In that case its latency is not quoted, but its counts are still valid.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
