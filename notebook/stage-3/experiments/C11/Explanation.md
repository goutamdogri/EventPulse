# C11 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Since step 4 of this stage every event goes through Avro, so the schema registry is now a dependency of both ingest-api and consumer-sink, but one that is invisible in normal operation because everything is cached. I want to find out what an outage of the registry really costs EventPulse: which processes keep working, which ones stop, whether anything is lost or dead-lettered, and how long it takes to recover once the registry is back. With the answer I can write the registry into the failure policy and the runbook as a real dependency (what to alert on, what not to do during an outage, e.g. no restarts or deploys), and decide whether the current startup and readiness rules are good enough.

## Hypothesis

Producers with cached schema ids keep working for known schemas but cannot register new ones; consumers fail on unknown ids. In EventPulse terms: a warm ingest-api never calls the registry after its startup lookup, so it keeps accepting events through any outage. A cold one (started during the outage) never gets its id, stays not ready and answers 503. A warm consumer-sink keeps storing records whose writer id it cached, but the first record with a new id stops its partition. A cold sink stops on the first record. Because the sink treats `RegistryUnavailableError` as transient and pauses the partition instead of classifying the record, nothing is dead-lettered and nothing is lost: the outage turns into lag, and the lag drains after the registry is back. A deploy (registering a schema) is impossible during the outage. A hung registry should give the same outcome as a stopped one, only slower (every call waits for the 2 s timeout). A real stop adds the registry's own restart time to the outage.

## Predictions (written before the run)

Trial timeline (t = seconds since k6 started): outage from t = 20 to t = 80 (in `stop` plus the registry's restart time R, which I have never measured; I guess 10 to 30 s for a JVM with a 512 MB heap reading a small `_schemas` topic). Load: 200 events/s to API A for 110 s = 22,000 events, plus 5 events/s to API N from t = 50 to 60 = 50 events.

1. **Warm API A does not notice the outage.** All 22,000 events accepted with 202 on the first try: `resp_503` = 0, `retried_attempts` = 0, in all three kinds. `api_a_registry_calls` = 1 (its startup lookup) per trial. `ep_schema_writer_ready` stays 1. Its p99 latency in the outage window is the same as in the warm window (within normal noise of a few ms). Reason: encoding is synchronous with the cached id; there is no code path from `POST /v1/events` to the registry.
2. **Warm API N also works.** All 50 new-id events accepted with 202. It looked up the v1 id before the outage.
3. **Deploy fails during the outage, works after.** `deploy_outage_exit` = 2 (registry error) in every kind. `deploy_outage_s`: about 0.5 to 1 s in `down` and `stop` (Node startup plus a refused connection), about 2.5 to 3 s in `hang` (startup plus one 2 s timeout). `deploy_after_exit` = 0.
4. **Cold API C never becomes ready during the outage.** `capi_ready_during_outage` = 0; all probe POSTs during the outage end with 503 (`schema_unavailable`) or 000 (not listening yet, while it boots): `probe_202` = 0 before recovery. Failed startup lookups in the 50 s it lives inside the outage, with waits 0.5, 1, 2, 4, then 5 s each:
   - `down`: 1 + 4 in the first 7.5 s, then (50 - 7.5) / 5 = 8.5 more: about 13.
   - `hang`: each try also costs 2 s: 2 + (0.5+2) + (1+2) + (2+2) + (4+2) = 17.5 s for 5 tries, then (50 - 17.5) / 7 = 4.6 more: about 9 to 10.
   - `stop`: like `down`, plus one more every 5 s of R.
   After recovery it is ready (`capi_ready_after_s`) within 0 to 5 s in `down` (the rest of the current wait, about 2.5 s on average), within 0 to 7 s in `hang` (a try that was swallowed waits its 2 s timeout first), and within R + 0 to 5 s in `stop`.
5. **Warm sink W keeps going until it meets the new id.** `w_cached_at_outage` = 1 (the v2 id). From t = 20 to 50 it inserts at about 200/s with 0 registry calls. The first v1 record (t about 50) blocks its partition, and at 5 records/s spread over 3 partitions by key, all 3 partitions have one within about 1 s, so W stops completely: `w_stall_at_s` about 31 to 33 s into the outage (its lag has to pass 400 = 2 s of input first). Its lag then grows at 200/s:
   - peak lag `down`: 200 x (80 - 50) = 6,000, plus up to 5 s of pause still running after recovery = up to 7,000.
   - `hang`: up to 200 x (30 + 7) = 7,400.
   - `stop`: 200 x (30 + R + 5), e.g. 13,000 for R = 30.
   Failed registry calls of W: one per partition per 5 s pause, 3 x 30 / 5 = about 18 in `down` (fewer in `hang`, about 10 to 15, because the attempts on the 3 partitions are serial and each waits 2 s; more in `stop`, + 3 x R / 5). `w_reg_chunk_fail` the same. After recovery W fetches the v1 id once (`w_registry_ok` = 2 in total: v2 at warm-up, v1 at recovery), `ep_schema_writer_ids_cached` goes to 2, and it catches up in `w_catchup_s` about 3 to 9 s (`down`), up to about 11 s (`hang`), R + 3 to 9 s (`stop`), mostly waiting for the pause, because writing 7,000 rows in 500-row chunks takes a few seconds at most.
6. **Cold sink C is "ready" but stores nothing until the registry is back.** It joins its group a few seconds after it starts, so `c_ready_after_start_s` is about 3 to 6 s (readiness only means "joined"). `ep_schema_writer_ids_cached` stays 0 and it inserts 0 rows during the outage. Its lag is everything produced so far: peak about 200 x 80 + 50 = 16,050 in `down` and `hang` (more, 200 x (80 + R), in `stop`). Failed registry calls: about 3 x 50 / 5 = 30 in `down`, fewer in `hang`, more in `stop`. After recovery it fetches 2 ids and catches up in `c_catchup_s` about 5 to 12 s (pause wait plus about 16,000 records, almost all duplicates because W already stored most of them).
7. **No data lost, nothing dead-lettered, nothing stored twice.** In every trial: `w_dlq` = `c_dlq` = `kafka_dlq_w` = `kafka_dlq_c` = 0; no `dlq_meta` rows; `ep_consumer_errors_total` unchanged; `rows_from_k6` = accepted = 22,050; `rows` = 22,050 + `probe_202`; `stored_twice` = 0.
8. **The registry ids survive a restart.** In `stop`, `ids_after` = `ids_before` (the registry reads them back from `_schemas`), so the warm caches stay valid.
9. **No process crashes or leaves its group.** `w_rebalances` = `c_rebalances` = 1 (the first join), no uptime reset, no growth in event-loop lag. The blocked sinks use almost no CPU during the outage (they wait on timers), and show a short CPU burst at recovery.
10. **The difference between the kinds is time, not outcome.** The outcome (what works, what fails, no loss) is the same in `down`, `hang` and `stop`. `hang` is slower everywhere (registry latency p99 about 2 s during the outage instead of about 1 ms, slower deploy failure, slower recovery of the cold API). `stop` is longer by R. If any outcome differs between kinds (for example a DLQ entry only in `hang`), that is the most important result of the experiment.

## Setup (planned)

| Item | Value |
| --- | --- |
| Server | ingest-api (`node --env-file=.env dist/main.js`): API A :8000 (writer events/v2, pinned 0,6), API N :8030 (writer events/v1) and API C :8031 (writer v2, cold) pinned 2,8. consumer-sink: sink W :8001 (reader v2, pinned 1), sink C :8002 (reader v2, cold, pinned 7). All reach the registry through toxiproxy (localhost:18081), `SCHEMA_REGISTRY_TIMEOUT_MS=2000`, `SCHEMA_INIT_RETRY_MAX_MS=5000`, `SINK_PAUSE_MS=5000`, Avro on, idempotency off, retry tiers off, DLQ on, dedup on |
| Sysctls | none changed |
| Route / generator | `POST /v1/events`, k6 `constant-arrival-rate` (200/s to API A for 110 s, 5/s to API N for 10 s from t = 50) through the shared `runner.sh`, pinned 4,10; probes by `run.sh` (1 POST/s to API C), monitor and CLI tools pinned 5,11 |
| Matrix | 3 outage kinds (`down`, `hang`, `stop`) x 3 repeats = 9 trials, order reversed in even repeats; each trial 20 s warm + 60 s outage + 30 s after; about 27 min in total; no separate probe runs |
| Dashboard | [C11 - Registry unavailable.json](../../../../infra/observability/dashboards/stage-3/C11%20-%20Registry%20unavailable.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` runs the 9 trials. Every trial starts with a fresh topic, a fresh registry subject (v1 and v2 of the real events schema), fresh processes and a restored registry (proxy enabled, no toxic, container running), so trials are independent.
2. In each trial the warm processes start and get their ids, k6 starts, and after 20 s the outage starts. The deploy probe runs 5 s into it, the cold processes start 10 s into it, and the new-id events arrive 30 to 40 s into it. After 60 s the registry is brought back and the deploy probe runs again. k6 runs to t = 110, then `run.sh` waits until both groups have read everything and audits Postgres, the DLQ topics and `dlq_meta`.
3. Numbers come from `trials.tsv` (one line per trial), the 1 s timeline in `captures/<testid>.timeline.tsv`, `summary.tsv` (API A latency and the row audit) and Prometheus for the time series. For each prediction I report the median and range over the 3 repeats of each kind.
4. A trial is valid if `dropped` = 0, the k6 CPU stays under about 70 %, the timeline shows `proxy` = 0 for the whole outage window (the outage really happened) and `proxy` = 1 again after it (it really ended), and the registry answered directly before the trial.
5. Decided now: a trial that fails rule 4 is discarded and re-run, not explained. A crash, a rebalance, a dead letter, a lost or doubled event, or a drain timeout is NOT a reason to discard: those are results.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
