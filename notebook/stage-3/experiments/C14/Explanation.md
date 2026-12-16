# C14 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 3 added Redis dedup, a unique key, Avro with a schema registry, and a transactional outbox, and I argued for each one from correctness alone. This experiment asks what each of them costs on this machine: throughput, p99, memory and disk. When I know that, I can say "this guarantee costs X" with a measured X, decide whether any of them is not worth its price, and write the correctness tax report that the stage asks for.

## Hypothesis

Every mechanism costs something measurable, but the costs are very unequal and they land in different places. I think the expensive ones are the ones that add a round trip or an index update per event (Redis dedup in the API, the unique key in the sink). I think the ones that add only in-process CPU of a microsecond or two (Avro) will disappear in the noise, and the registry will cost nothing per event at all because the schema id is cached. The outbox will cost nothing for events, because events do not go through it, and a visible amount for config changes.

## Predictions (written before the run)

The baseline for the arithmetic is K1: the API with JSON and no Redis levelled off at about 8,100 accepted req/s on CPUs 0,6. Two logical CPUs for 8,100 req/s is about 2 / 8,100 = 245 µs of CPU per request (assuming the API's CPUs were the bottleneck there).

1. **Redis dedup: plateau about 25 % lower.** Two Lua calls (acquire, complete) with their serialising and parsing should add about 80 µs of CPU per request. 245 / (245 + 80) = 0.75, so `all_off` about 8,100 and `no_avro` about 6,100. I would accept anything from -15 % to -35 %. The knee should move down by one or two steps of 1,000 req/s.
2. **Redis dedup: p99 at 3,000 req/s goes up by 2 to 10 ms** (`no_avro` minus `all_off`, and `all_on` minus `no_redis`). The two round trips themselves are under 1 ms each; the rest is longer queues.
3. **Avro encode: less than 3 % of plateau.** ADR 0005 measured +1.2 µs per event, and 1.2 / 245 = 0.5 %. `no_redis` should be indistinguishable from `all_off`, and `all_on` from `no_avro`, inside the spread of the repeats (about ±4 % in K1). The knee should not move by more than one step.
4. **All on against all off: about 25 % lower plateau**, so roughly 6,000 against 8,100, and almost all of it is Redis. The two costs should add up: (`all_off` - `all_on`) close to (`all_off` - `no_avro`) + (`all_off` - `no_redis`).
5. **Unique key: drain rate 10 to 25 % lower** (`avro_key` against `avro_nokey`). The commit is shared by 500 rows but the random B-tree insert is paid per row, and Postgres should be the bottleneck of a drain.
6. **Unique index size: 60 to 75 MB after 1,000,000 rows.** About 45 bytes per entry at about 70 % page fill: 45 / 0.7 = 64 bytes per row.
7. **Avro decode: less than 5 % of drain rate** (`avro_key` against `json_key`). +1.1 µs per event in a process that should mostly be waiting for Postgres.
8. **Registry: 1 request per API process and at most about 1 per sink process, with 1,000,000 events going through.** `registry_reqs` should be the same small number at 2,000 req/s and at 8,000 req/s. A number that grows with the rate would disprove the caching claim.
9. **Redis memory: about 276 MB per million keys** (276 bytes per key, ADR 0004). I would accept 220 to 340.
10. **Outbox, latency: PUT p50 at 300 req/s goes up by 0.3 to 1 ms.** Three more statements in the transaction (transaction check, insert, notify), each a local round trip of 0.1 to 0.3 ms, and the same single commit.
11. **Outbox, throughput: max PUT rate 20 to 35 % lower.** With a pool of 5 connections the rate is about 5 / (time one connection is held). If a PUT holds a connection for 3 ms today and 4 ms with the outbox, that is 1,667 against 1,250 per second, -25 %. The global lock that NOTIFY takes at commit could push this further.
12. **Relay running at the same time: up to 15 % lower max PUT rate than `outbox` alone**, because the relay reads and updates the same table on the same Postgres. At 300 req/s it should keep up (`unpublished_at_end` near 0); in the max pass I expect a backlog.

What I expect not to change: 202s must equal records in the topic in every arm, every drain must store exactly as many rows as there are records, and `no_outbox` must write 0 outbox rows. These are not costs, they are the checks that an arm did what its name says.

## Setup (planned)

| Item | Value |
|---|---|
| Server | `node dist/main.js` of ingest-api, consumer-sink x3, admin-api, outbox-relay, started by `run.sh`. Pinning per part is in the README |
| Producer settings | acks=all, idempotent producer, key = event_id, batches up to 500 messages or 5 ms, 6 partitions, RF 3, min ISR 2 |
| Sink settings | 500 rows per transaction, 2 partitions concurrently per sink, Postgres 15 reached directly (no pgbouncer) |
| Sysctls | none changed |
| Route / generator | A: `POST /v1/events`, about 500 B, k6 constant-arrival-rate on CPUs 3,9,4,10. C: `PUT /v1/admin/tenants/:id/config`, constant-arrival-rate 300/s then constant-vus 50, on CPUs 3,9 |
| Matrix | A: 7 rates x 4 arms x 3 repeats x 45 s. B: 3 arms x 3 repeats x 1,000,000 records. C: 3 arms x 3 repeats x 2 passes x 60 s. No probe runs. About 3 hours |
| Dashboard | [C14 - The correctness tax](../../../../infra/observability/dashboards/stage-3/C14%20-%20The%20correctness%20tax.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. **Part A.** For every repeat and every rate, run the four arms back to back, in an order that rotates. Each run gets a fresh topic, a fresh API process and an empty Redis database, then 15 s of warm-up that is not measured and 45 s that are.
2. Read the knee (highest rate where at least 2 of 3 runs have accepted >= 95 % of offered, p99 < 500 ms, errors < 0.1 %) and the plateau (median over repeats of the best accepted req/s) from `knee.tsv`. Compare p99 between arms at 3,000 req/s, median of the 3 repeats.
3. **Part B.** Fill one Avro and one JSON topic with 1,000,000 events each through the API, reading Redis memory around the Avro fill. Then drain them into empty tables, three arms per repeat in rotating order. Read rows/s from the first insert seen to the last, and the size of `events_pkey` after each key arm.
4. **Part C.** For every repeat and arm: empty outbox, fresh admin-api, 10 s warm-up, 60 s at 300 PUT/s for latency, 60 s with 50 clients back to back for the maximum rate.
5. A cost is reported as median of the arm with the mechanism against median of its twin without it, together with the range of the 3 repeats. If the two ranges overlap I call it "not distinguishable", whatever the medians say.
6. Criteria for discarding, decided now:
   - Part A: a step with k6 CPUs over 70 % cannot be used to claim a server knee (the knee is then "at least" the previous step). Dropped iterations above the knee do not discard a run, because being unable to keep up is the finding.
   - Part A: a run of a Redis arm with `idem_new` far from its 202 count, or a run of a no-Redis arm with `idem_new` > 0, is discarded.
   - Part A: a run with `LOST` in the audit column is discarded and investigated.
   - Part B: a drain with status other than `ok` (stall, timeout, row count not equal to record count) is discarded.
   - Part C: a pass with more than 1 % non-200 answers is discarded, and so is a `no_outbox` pass with `outbox_rows` > 0.
7. Predictions above are not edited after the first measured run.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
