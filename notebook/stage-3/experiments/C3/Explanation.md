# C3 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know exactly where at-least-once duplicates come from in EventPulse, with proof: if a process dies at each named step of the API, the consumer and the outbox relay, what gets produced twice, what gets processed twice, what gets stored twice, and what gets lost. The crash matrix test (`make crash-matrix`) answers this once per point, on a small idle setup (5,000 events already waiting in Kafka, or 200 requests sent one after another). C3 asks the same question while real traffic is flowing, because then a crash does not stop one request or one chunk but everything in flight at that moment. Once I know this, I can say which duplicates `docs/delivery-guarantees.md` has to accept and absorb (and where), which ones never happen, and whether the claim "stored exactly once, nothing lost" survives a crash under load.

## Hypothesis

From the PRD: crash points before the database commit lose nothing and duplicate nothing visible; a crash between the database commit and the offset commit duplicates processing but not storage.

The mechanism I think is behind it:

- **Consumer.** The sink commits the Kafka offset only after the Postgres transaction has committed. If it dies before the commit, the transaction is rolled back and nothing of the chunk exists; the next owner of the partition reads the chunk again from the last committed offset and stores it for the first time. If it dies after the DB commit but before the offset commit, the rows exist but Kafka does not know, so the chunk is read and written again; `ON CONFLICT (tenant_id, event_id) DO NOTHING` turns the second write into a counted duplicate (`cause="reprocessed"`) instead of a second row.
- **API.** The idempotency key is "in progress" in Redis from `begin` until `complete`. If the API dies in between, the key is stranded: the client's retry gets 409 until the inflight TTL (30 s) frees the key, then it is a first attempt again and produces again. If the first record had already reached Kafka, that is a duplicate in Kafka, which the sink absorbs (`cause="redelivered"`). If the API dies after `complete`, the retry gets the stored answer (`Idempotent-Replayed: true`) and nothing is produced again.
- **Relay.** The relay marks `published_at` only after Kafka acked the batch. If it dies in between, the rows stay unpublished and the next relay publishes them again: duplicates on the config topic, never a lost change.

What I add for "under load": a crash point names the state of ONE request or ONE chunk, but SIGKILL stops the whole process. Every other request or chunk in flight at that instant is cut at whatever step it had reached. So I expect a crash point that is "clean" in the crash matrix (for example `api:before-produce`) can still cause a few duplicates under load, through the other requests that were in flight. Storage must still end with every event exactly once.

## Predictions (written before the run)

Load per cell: 500 events/s for 60 s (30,000 events) and 20 config changes/s. 6 partitions, 3 sinks, 2 partitions per sink. Crash at about 20 s.

1. **Storage, every cell:** `stored_twice` = 0, `missing` = 0, `extra` = 0 for the events lane, and `cfg_lost` = 0 for the config lane, in all 27 cells. `gave_up` = 0. This is the part of the hypothesis I am most sure of: the primary key and `ON CONFLICT DO NOTHING` make a second row impossible, and the client retries until it gets a 202. If any of these is not 0, the delivery guarantees document is wrong.

2. **How many requests are in flight in the API at the kill.** Little's law: in flight = rate x time in the system. At 500 req/s and about 5 to 10 ms per request (Redis `begin`, produce with acks=all to 3 brokers, Redis `complete`), that is 500 x 0.005 to 0.010 = 2.5 to 5 requests. The producer batches for at most 5 ms with one batch in flight, so about 500 x 0.005 = 2 to 3 records are on the wire at any time. These few requests are the only ones that can be stranded.

3. **Duplicates produced (Kafka records beyond one per event), api cells:**
   - `api:before-produce`: 0 to about 5. The crashing request never produced, but the other requests of the batch on the wire may already be appended by the broker even though their API died. Their keys are stranded, the retry after 30 s produces again. My guess is that most repeats show 1 to 3, not 0. This is the "under load" effect from the hypothesis.
   - `api:after-produce-before-complete`: at least 1 (the crashing request itself is in Kafka and its key is stranded), probably 1 to 5.
   - `api:after-complete-before-response`: 0 to about 5 from the other in-flight requests; the crashing request itself is replayed, not produced again. `replayed` >= 1.
   - `sink_dup_redelivered` = `dup_produced` in every api cell (every extra Kafka record of an event becomes one absorbed duplicate at the sink). `sink_dup_reprocessed` = 0 (the consumers were not touched).
   - Consumer and relay cells: `dup_produced` = 0.

4. **Client-visible recovery, api cells.** The restart (node start, Kafka producer, schema id from the registry) takes about 1 to 4 s (I have not measured it on this setup). Events arriving in that time get "connection refused" and retry: about 500 x 2 s = 1,000 events need a retry, and they recover in about the restart time. The 2 to 5 stranded keys get 409 until the inflight TTL frees them: `client_recover_max_ms` about 30,000 to 32,000 ms (30 s TTL, plus up to 1 s of client back-off) in `api:before-produce` and `api:after-produce-before-complete`. In `api:after-complete-before-response` the crashing request is already complete, but the other in-flight ones are not, so I expect about 30 s there too. In consumer and relay cells the client should notice nothing: `retried` = 0.

5. **Consumer cells, recovery.** The killed sink owned 2 of the 6 partitions. Its restarted copy starts in about 1 to 2 s, but the group only gives its partitions away after the dead member's session expires (6 s) and the group rebalances. So `down_s` (kill to "the restarted sink has partitions") is about 6 to 8 s. Meanwhile 2 partitions x (500 / 6 = 83 events/s) x 7 s = about 1,200 events pile up, so `max_lag` is about 1,000 to 2,500. The sinks write thousands of rows/s, so the catch-up takes about 1 s: `caught_s` about 7 to 10 s. `pipe_max_s` (stored_at - received_at) about the same, 7 to 10 s. For comparison, the crash matrix showed 11 s with a 10 s session timeout.

6. **Consumer cells, duplicates processed (`sink_dup_reprocessed`).**
   - `consumer:after-db-commit`: about `crash_rows`, the size of the chunk at the crash (written to the fault line). Under live load a partition gets only 83 events/s and the sink takes whatever is there, so I expect small chunks: about 1 to 50 rows, much less than the 91 to 500 rows of the crash matrix, where a backlog filled 500-row chunks.
   - `consumer:before-parse`, `consumer:before-insert`, `consumer:after-insert-before-commit`: 0 from the crashed chunk itself (nothing was committed). BUT the same sink processes 2 partitions at once, and the rebalance revokes partitions from the other sinks while they may be writing a chunk ("revoked while writing: the new owner reads this chunk again"). So a few reprocessed rows can show up in ANY consumer cell. I expect 0 in most of these cells and at most a few chunks (tens of rows) in some.
   - `consumer:after-offset-commit` (the control): 0, apart from the same rebalance effect.
   - `dup_produced` = 0 and `sink_dup_redelivered` = 0 in all consumer cells.

7. **Relay cell (`relay:after-publish-before-mark`).** With LISTEN, the relay wakes up on almost every PUT, so at 20 PUTs/s a batch holds about 1 to 2 rows. The rows of the batch at the crash are published again: `cfg_dups` about 1 to 3 (the crash matrix had 50 because it used fixed 50-row batches). `relay_republished` = `cfg_dups`, `cfg_attempts_gt1` >= `cfg_dups`. The restart and taking the advisory lock take about 1 to 3 s; 20 rows/s x 2 s = 40 rows pile up, less than one batch of 100, so `caught_s` is about 2 to 4 s. The events lane is untouched: `dup_produced` = 0, reprocessed = 0.

8. **What I expect NOT to change:** the events lane in relay cells, the config lane in api and consumer cells (`cfg_dups` = 0), and the API latency in consumer and relay cells (the client cannot see a consumer or relay crash).

## Setup (planned)

| Item              | Value                                                                                                                                                                                                                          |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Server            | ingest-api (`node --env-file=.env dist/main.js`, cpus 0,6): acks=all, idempotent producer, key = event_id, idempotency on, `IDEM_INFLIGHT_TTL_S=30`. 3 consumer-sinks (cpus 1, 7, 1), 500-row chunks, 2 partitions in parallel per sink, session timeout 6 s. admin-api + outbox-relay (cpus 5,11), one active relay, batch 100, LISTEN on |
| Sysctls           | none changed                                                                                                                                                                                                                   |
| Route / generator | `POST /v1/events` (500/s, retrying client) and `PUT /v1/admin/tenants/<t>/config` (20/s), k6 `constant-arrival-rate`, two scenarios, k6 on cpus 4,10, through `loadtests/k6/runner.sh`                                         |
| Matrix            | 9 crash points x 3 repeats = 27 cells of 65 s of load each (60 s sending), crash at about 20 s, points rotated per repeat. No probe runs. About 48 min                                                                          |
| Dashboard         | [C3 - Crash at every step.json](../../../../infra/observability/dashboards/stage-3/C3%20-%20Crash%20at%20every%20step.json)                                                                                                     |
| Versions          | filled in after the run from env.txt                                                                                                                                                                                           |

## Method (planned)

1. `run.sh` creates a fresh events topic and config topic per repeat (6 partitions, RF 3, min ISR 2), starts the API, 3 sinks, admin-api and the relay, and runs the 9 cells in a rotated order.
2. Each cell has its own RUN_ID (the first block of every event_id), so cells never share keys or rows. The API is restarted armed before each api cell; consumer-sink 1 or the relay is armed through `POST /debug/faults` at 20 s.
3. The killed process is restarted at once without the fault. `run.sh` records the kill time, `down_s` and `caught_s`.
4. After the cell: wait until the events group's lag is 0 and no outbox row of the topic is unpublished, then audit both lanes (sql/audit.sql, topic end offsets, sink counters by cause, outbox rows vs event_id headers on the config topic) and write one line to crash.tsv.
5. All 27 cells are measured; there are no probe runs (nothing heavy runs during a cell).
6. Rules decided now:
   - A cell counts only if `crashed` = yes (the fault line was in the log, so the process died AT the point, not for another reason). A NO_CRASH cell is reported but not used.
   - A cell with k6 `dropped` > 0 is invalid: some events were never sent, so `missing` would be meaningless. The same holds if `gave_up` > 0 because the client gave up, not because the pipeline lost something (it would be reported as a separate finding).
   - k6 CPU above about 70 % during a cell, or a second process restart in the cell that the script did not do, makes the cell suspicious; I note it instead of using its recovery times.
   - Duplicate counts are compared per point over the 3 repeats (median and range). Recovery times are judged against the session timeout and the inflight TTL, not against each other.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
