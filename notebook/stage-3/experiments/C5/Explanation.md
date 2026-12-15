# C5 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The API's dedup keys live in one Redis that has no persistence, and `IDEM_FAILURE_POLICY` decides what ingest does when that Redis is flushed, killed or slow. I want to measure what each policy really costs for each kind of Redis failure: how long ingest is unavailable, how many duplicate records reach Kafka and the sink, what happens to latency, and whether storage stays at exactly one row per event. With those numbers I can write down an explicit, measured failure policy for this dependency (which policy is the default, and why) instead of a guess, and I know what a Redis incident will look like on the dashboards.

## Hypothesis

Flushing or killing Redis in the middle of a run sends duplicates to Kafka, but not into storage: the sink's primary key `(tenant_id, event_id)` stops them. With `IDEM_FAILURE_POLICY=closed` ingest is unavailable (503) for as long as the API cannot use Redis; with `open` ingest stays available and pays for it with duplicate load on Kafka and the sink.

The mechanism I think is behind it: a copy of an event is only stopped at the API if its key is in Redis AND the API can ask Redis when the copy arrives. A flush or a restart (Redis has no persistence) removes the keys, so the next copy of anything accepted before is produced again under either policy. While Redis cannot be reached, `open` produces every request without a key (so even the first copy after recovery is produced again), and `closed` refuses every request, so nothing is produced at all. A slow Redis below the command timeout is not a failure for the API, just a slower request.

## Predictions (written before the run)

The stream of one pass: 1000 req/s for 90 s = 90,000 slots. Every 5th slot is a retry of the new event sent 10 s (10,000 slots) earlier; the first 10 s of retry slots send nothing. So 72,000 new events (800/s) and 90,000/5 - 10,000/5 = 16,000 retries (200/s). Only 1 new event in 4 is ever retried. The fault starts at t = 30 s. Without a fault: 72,000 rows, 72,000 records in Kafka, 16,000 retries all `replayed`, 0 duplicates.

I call U the time the API cannot use Redis, from the fault start until the breaker is closed again. For kill: 30 s + Redis start (about 1 s) + reconnect backoff (0 to 2 s) + one breaker cooldown for the probe (0 to 2 s), so U is about 31 to 35 s; I use U ≈ 32 s. For timeout: 30 s + the next half-open probe after the toxic is removed (0 to 2 s), so U ≈ 31 s.

1. **flush, both policies (the policy does not matter).** Retries in [30, 40) s retry events sent in [20, 30) s, whose keys were just deleted: they look new and are produced again. Duplicates = 200/s x 10 s = **2,000** (plus a handful: requests in flight at the flush instant lose their inflight key, `complete_lost` ≈ rate x request time ≈ 1000 x 5 ms = about 5, and their retry is also a duplicate). `idem_new` = 72,000 + 2,000 = 74,000, `replayed` = 16,000 - 2,000 = 14,000, Kafka records = 74,000, rows = 72,000, 503 = 0, `fail_open` = `fail_closed` = 0, `recover_s` = 0. The flush cells of the two policies should be the same within noise.
2. **kill, open.** Every request during U is `fail_open` (202, produced, no key): `fail_open` ≈ 1000 x 32 = **32,000** (31,000 to 35,000). Duplicates: every retry during U (its original was produced, and no key can be read), plus every retry in the 10 s after U (its original was produced during U without a key): 200 x (U + 10) ≈ 200 x 42 = **8,400** (8,200 to 9,000). Kafka records ≈ 72,000 + 8,400 = 80,400, rows = 72,000, `replayed` ≈ 16,000 - 8,400 = 7,600, 503 = 0. Latency during the outage about the same as before or lower (no Redis call at all once the breaker is open; I think the first calls fail fast because the client is disconnected and has no offline queue, not verified).
3. **kill, closed.** Every request during U gets 503: ≈ **32,000** (25,600 ≈ 800 x 32 first attempts + 6,400 ≈ 200 x 32 retries). **0 duplicates**: retries during U are refused, and the retries in the 10 s after U retry events that were refused, so they are first copies, not duplicates. Those 200 x 10 = 2,000 retried events get stored. Rows ≈ 72,000 - 25,600 + 2,000 = **48,400**; Kafka records = rows. Closed shows 0 duplicates here only because the outage (32 s) is longer than the retry lag (10 s): the keys of events sent in [20, 30) s are lost by the restart, but their retries all fall inside the outage. With an outage shorter than the retry lag, closed would also produce duplicates after recovery.
4. **timeout (200 ms > 50 ms timeout), open.** The same shape as kill/open, because to the policy an unanswered call and a dead Redis are the same: `fail_open` ≈ 1000 x 31 = **31,000**, duplicates ≈ 200 x (31 + 10) = **8,200**, rows = 72,000. Differences from kill: `ep_idem_redis_connected` stays 1 the whole time (the TCP connection is fine), Redis keeps its keys (nothing restarts), `recover_s` is 0 to 2 s. `redis_errors` is small: about 50 requests that called Redis before the 5th failure was counted (1000 req/s x 50 ms) plus one probe every 2 s (about 15), so roughly 50 to 100. Each of them waited 50 ms; that is about 0.2 % of the requests in the window, so p99 hardly moves; the max latency in the window should be about 50 ms + the normal latency.
5. **timeout, closed.** 503 ≈ **31,000**, **0 duplicates**, rows ≈ 72,000 - 800 x 31 + 2,000 = **49,200**.
6. **slow (20 ms < 50 ms timeout), both policies.** No errors, no `fail_open`, no 503, 0 duplicates, rows 72,000. Every Redis round trip takes about 20 ms more. A new event makes two (`acquire`, then `complete` after the Kafka ack), so it gets about **+40 ms**; a replayed retry makes one, so about **+20 ms**. k6 p50 during the window ≈ p50 before + 40 ms. Requests in flight at the API go up by about 1000 x 0.04 = **+40** (Little's law). The `ok=true` Redis latency p99 goes from under 1 ms to about 20 ms.
7. **Storage.** In every cell: `conflicts` = 0, `audit` = ok (every first attempt that got a 202 is stored, and rows never exceed the new events sent), rows never above 72,000. Duplicates show up in Kafka and in `ep_sink_duplicates_total`, never as extra rows.

What I expect NOT to change in any cell:

- Rows above 72,000 or a `MISMATCH` audit (that would be loss or a double row).
- 503 with a reason other than `idempotency_unavailable`, `resp_other`, dropped iterations, evictions, `in_progress` (all 0).
- Anything in slow and flush that depends on the policy.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | ingest-api `node --env-file=.env dist/main.js` pinned to CPUs 0,6, restarted per cell. acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=true`, `IDEM_TTL_S=600`, `IDEM_FAILURE_POLICY` = open or closed, Redis through toxiproxy (`redis://localhost:16379/0`), `REDIS_COMMAND_TIMEOUT_MS=50`, `IDEM_BREAKER_FAILURES=5`, `IDEM_BREAKER_COOLDOWN_MS=2000`. 3 consumer-sinks pinned to 1, 7, 1 with `SINK_DEDUP=true`, 500-row chunks. Kafka 3 brokers on 2,8,3,9. Postgres, Redis (no persistence, `noeviction`, 1 GB), toxiproxy and monitoring on 5,11. |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, one tenant (`c5-t1`). k6 `constant-arrival-rate` 1000 req/s for 90 s through `loadtests/k6/runner.sh`, pinned to 4,10. 80 % new events, 20 % retries of the event sent 10 s earlier (byte-for-byte the same request). |
| Faults            | at t = 30 s after the API's first request: `flush` (`FLUSHALL`), `kill` (`docker kill ep-redis` for 30 s, then `docker start`), `slow` (toxiproxy latency 20 ms on replies for 30 s), `timeout` (200 ms for 30 s) |
| Matrix            | 4 faults x 2 policies x 3 repeats = 24 passes of 90 s, policy order flipped every other repeat. Fresh RUN_ID per cell, fresh topic and group per repeat. About 52 min. No probe runs. |
| Dashboard         | [C5 - Redis loss and failure policy.json](../../../../infra/observability/dashboards/stage-3/C5%20-%20Redis%20loss%20and%20failure%20policy.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. For each repeat, `run.sh` creates a fresh topic and starts the 3 sinks in a new group. For each cell it makes sure Redis is up and the proxy has no toxic, starts the API with the cell's policy, waits until the API is connected to Redis, and starts k6.
2. It waits for the API's first request, sleeps 30 s, snapshots every counter, applies the fault, ends it (flush: 10 s later, kill: after 30 s when Redis answers `PING`, toxics: after 30 s), snapshots again, and measures how long the API needs to be connected with a closed breaker (`recover_s`). After k6 and the drain it snapshots a last time and counts the cell's rows. The four snapshots split each cell into before / during / after.
3. Headline numbers per fault and policy: 503 count, `fail_open`, duplicates (`ep_sink_duplicates_total`) and Kafka records added, rows and audit, `recover_s`, and k6 p50/p99 per window from Prometheus. Each is reported as the median and range of the 3 repeats.
4. Criteria for discarding a cell, decided now: dropped iterations > 0; status other than `ok` (k6 failed, drain timeout, `NOT_RECOVERED`, `REDIS_AUTORESTARTED`, `NO_TRAFFIC`); any 503 with a reason other than `idempotency_unavailable`; Redis evictions > 0; k6 CPU above ~70 %. A `MISMATCH` audit or a conflict is NOT a reason to discard: it is a finding to investigate.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
