# C7 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

C6 sent the second request after the first one had finished. Real retries are not that polite: a client with a short timeout, a retrying proxy or a double click sends the same request while the first is still being produced. I want to know whether the API's Redis `SET NX` really lets only one of many simultaneous identical requests produce, what the others are told, and what happens to a key when the request that holds it dies half-way. That tells me whether the `inflight` state and its separate, short TTL (`IDEM_INFLIGHT_TTL_S`) are designed right, how long a crash locks a key out, and what the price of a shorter or longer inflight TTL is.

## Hypothesis

With `SET NX`, exactly one of 50 simultaneous identical requests produces the event; the other 49 get 409 (the key is still inflight) or the stored result (202, replayed). Redis runs the acquire script one at a time, so there is no window in which two requests both see a free key.

When the winner dies after Kafka acknowledged its event and before it marks the key done, the key stays `inflight`. Every retry gets 409 until the inflight TTL, counted from the moment the winner took the key, runs out. Then the next retry becomes a new winner and produces the event a second time. Kafka then holds two copies, and the sink's primary key keeps one row. The TTL is the only thing that unblocks the key, so the time a key is locked out after a crash is the inflight TTL, almost to the millisecond, and it does not depend on how fast the API restarts (as long as the restart is faster than the TTL).

## Predictions (written before the run)

### Part 1: bursts (6 bursts/s x 50 requests, 60 s, IDEM on and off)

One pass: 6 x 60 = **360 bursts** = 360 x 50 = **18,000 first requests**.

**IDEM on:**

1. **Exactly one winner in every burst**: `bursts_new1` = 360, `bursts_new0` = `bursts_new_many` = 0 in all 3 passes. API `idem_new` = 360. Kafka records = 360, every event_id with exactly 1 record (`keys_1rec` = 360, `keys_more` = 0). Rows = 360, sink duplicates = 0.
2. **The 49 losers mostly get 409, not the replay.** The winner needs, after its own SET NX: up to 5 ms of batch wait + a Kafka round trip with acks=all (on this machine I guess 3 to 10 ms) + one Redis call, so roughly 8 to 15 ms before the key is done. The 50 requests of a burst reach Redis within the time the event loop needs to parse and hash them: about 50 x 0.1 to 0.2 ms = 5 to 10 ms. So most of them, maybe all, run their SET NX while the key is still inflight. I predict **`first_409` at least 90 % of the 17,640 losers (360 x 49)**, i.e. at least 15,876 per pass, and `first_replayed` the rest. I am least sure about this number: if the event loop is slower than I think, the late requests of a burst see `done` and get the replay.
3. **The retry after Retry-After (1 s) is always a replay**: `retry_replayed` = `first_409`, `retry_new` = `retry_409` = 0. One second is about 100 times the winner's produce time.
4. **The age of the inflight key a 409 found** (`ep_idem_inflight_age_seconds`): p50 a few ms, p99 below 25 ms. That is the winner's produce time seen from the losers.
5. **Latency**: the first send's p50 is a loser's (Redis only) and its p99 includes the winner (Kafka). I guess p50 around 5 ms (queueing behind the other requests of the burst in the event loop, not Redis), p99 15 to 30 ms. The retry's p50 is lower than the first send's (one request at a time, no burst), around 1 to 2 ms.
6. **No Redis failures, no complete failures, no conn_error, 0 dropped iterations.** The load is 300 first requests/s + up to about 294 retries/s, about the 340 requests/s that C6 sends. (The API's CPU must stay below about 70 %, otherwise prediction 2 measures CPU queueing.)

**IDEM off:**

7. Every request produces: `first_new` = 18,000, `bursts_new_many` = 360, no 409 (so no retry). Kafka records = **18,000**, every event_id with exactly 50 records (`keys_max_rec` = 50). Rows = **360**, sink duplicates = 18,000 - 360 = **17,640**.
8. The first send's p50 is higher than with IDEM on (every request waits for Kafka), I guess 10 to 30 ms.

### Part 2: crash between produce and complete (20 keys x 50 requests at once, inflight TTL 10 s and 30 s)

9. **The crash fires in every trial** (`fault_line` = yes), and **no key is done at the kill** (`done_at_kill` = 0): the first winner to get its ack is killed before any winner can run its "mark done". This is true for any batch size, because all acks of a batch resolve before any of them reaches the Redis call.
10. **Most losers get no answer at all.** 1,000 requests arrive at once, but the API only gets through as many as its event loop handles in the 10 to 20 ms until the first ack, about 50 to 150 at 0.1 to 0.2 ms each. So I predict `crash_409` between 30 and 150 and `crash_conn_error` the rest (850 to 970). `crash_new` = `crash_replayed` = 0. This is the part of "what do the losers experience" I find most important: from the client's side, a loser that got no answer cannot tell whether its event was stored.
11. **Stuck inflight keys**: most of the 20 keys were taken before the kill, because one processed request per key is enough. I predict `inflight_at_kill` between 15 and 20 (the rest `absent_at_kill`). Their PTTL at the kill is the TTL minus the few milliseconds since they were taken: 9,950 to 10,000 ms (TTL 10) and 29,950 to 30,000 ms (TTL 30). `oldest_inflight_age_ms` below 50.
12. **Events already in Kafka at the kill** (`kafka_at_kill`) = the size of the first producer batch: the winners whose produce was queued in the first 5 ms batch window. I predict between 1 and 20, most likely 5 to 15. At least 1 in every trial (the winner that hit the crash point).
13. **API down time** (`down_s`, kill to the restarted API ready, including the Redis listing and the offsets read): 2 to 5 s, the same for both TTLs.
14. **Recovery time of a stuck key** (`recover_ms`, kill to its first 202, keys that got 409 first): TTL x 1000 - the age at the kill + up to one poll interval (250 ms). TTL 10: **between 9,950 and 10,300 ms**, median about 10,100. TTL 30: **between 29,950 and 30,300 ms**, median about 30,100. Three times longer for TTL 30, and in both cases much longer than `down_s`: the restart is not what the clients wait for.
15. **Keys that were never taken** (`absent_at_kill`) recover as soon as the API is back: `recover_ms_med_nowait` about `down_s` x 1000. If there are none, this column is NA.
16. **409s while recovering** (`recover_409`): each stuck key polls every 250 ms from the restart until the TTL: (TTL - down_s) / 0.25 per key. With down_s = 3 s and 18 stuck keys: (10 - 3) / 0.25 x 18 = **about 500** for TTL 10, and (30 - 3) / 0.25 x 18 = **about 1,950** for TTL 30.
17. **Every key recovers as `new`** (`keys_recovered_new` = 20, `keys_recovered_replayed` = `keys_gave_up` = 0): no key was ever marked done, so the first 202 after the TTL is always a new produce. The request after that is a replay (`after_replayed` = 20, `after_new` = 0). The inflight age seen by the 409s climbs to the TTL and then stops (2.1 panel).
18. **Kafka holds two copies of every key that was in Kafka at the kill**: `keys_more` = `kafka_at_kill`, `keys_max_rec` = 2, `kafka` = 20 + `kafka_at_kill`. **Postgres still holds exactly one row per key** (rows = distinct_ids = 20), and the sink counts `dups` = `kafka_at_kill`. So "exactly one event produced" is true for storage but not for Kafka after a crash at this point.
19. `ep_idem_complete_failures_total` stays 0 in both TTLs: the dead process never gets to count, and the restarted one never finds its inflight gone.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | ingest-api `node --env-file=.env dist/main.js`, started by `run.sh` per pass (twice per crash trial: armed, then clean), `taskset -c 0,6`. acks=all, idempotent producer, `BATCH_MAX_WAIT_MS=5`, `BATCH_MAX_IN_FLIGHT=1`, key = event_id, `IDEM_TTL_S=600`, `IDEM_FAILURE_POLICY=closed`, `RETRY_AFTER_S=1`, `KAFKA_SEND_TIMEOUT_MS` default 5000. Part 1: `IDEM_INFLIGHT_TTL_S=30`. Crash trials: `DEBUG_FAULTS=true FAULTS=api:after-produce-before-complete@1` on the first start. 3 consumer-sinks (cpus 1, 7, 1) with `SINK_DEDUP=true` |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, no Idempotency-Key header (key = event_id). k6 via `loadtests/k6/runner.sh`, `taskset -c 4,10`. Part 1: `constant-arrival-rate` 6 bursts/s, each `http.batch` of 50 identical requests (`batchPerHost` 50), 409s retried once after Retry-After. Part 2: `per-vu-iterations`, 20 VUs x 1 burst of 50, synchronised start; recover: 20 VUs polling every 250 ms |
| Matrix            | Part 1: IDEM {on, off} x 3 repeats x 60 s, order flipped every other repeat. Part 2: IDEM_INFLIGHT_TTL_S {10, 30} x 3 repeats, one crash trial each, order flipped every other repeat. About 26 min |
| Dashboard         | [C7 - Concurrent identical requests.json](../../../../infra/observability/dashboards/stage-3/C7%20-%20Concurrent%20identical%20requests.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Part 1, for each repeat and variant: fresh topic (6 partitions, RF 3, min ISR 2), fresh sinks and group, fresh API with the pass's `IDEM_ENABLED`, fresh RUN_ID. Snapshot the API and sink counters, run k6 for 60 s, wait until the sinks' lag is 0, snapshot again, stop the API and sinks, dump every Kafka key partition by partition, count rows per event_id in Postgres. One line in `passes.tsv` and in `summary.tsv`.
2. Part 2, for each repeat and TTL: fresh topic and sinks; API started armed with the TTL; k6 crash burst; watch the API pid; at its death list every crash key in Redis (value and PTTL in one Lua call) and read the topic's end offsets; restart the API without the fault; k6 recover phase; drain; Kafka key dump and rows per key. One line in `crash.tsv`.
3. The headline numbers are the medians and ranges over the 3 repeats: bursts with one winner, 409 share of the losers, Kafka records and rows per key (part 1); stuck keys, records in Kafka at the kill, recovery time, Kafka copies and rows per key (part 2).
4. A burst pass is discarded if: k6 dropped iterations > 0, any `conn_error` or `other` in it, any Redis failure (`fail_open` / `fail_closed` > 0), the drain timed out or the key dump came out short, or the API's CPU group was above 70 % busy for most of the pass (then the 409 / replay split measures CPU queueing).
5. A crash trial is discarded if: the API did not die with the fault line (`NO_CRASH`, `DIED_OTHERWISE`), the restart failed, the drain timed out or the key dump came out short. A key that gave up (`keys_gave_up` > 0) is not a reason to discard; it is a result.
6. If a pass or trial is discarded, I re-run that one cell with the same settings and a new RESULTS_NAME, and say so.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
