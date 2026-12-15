# C6 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The API's idempotency check compares a sha256 of the canonical event, and `docs/api-contract.md` promises two things with it: a key reused for a different event gets 422 and nothing is produced, and the same event written differently (key order, whitespace, number form, Unicode form, time zone) is a replay. I want to test both promises against the running API, case by case, and see what reaches Kafka and storage in each case, with the API check on and with it off. Then I can say which differences the canonical hash really ignores and which it catches, whether the API and the sink agree on what "same" means, and whether canonical hashing as it is now is a contract I can keep or one with holes I have to document.

## Hypothesis

The second request with a used key is rejected with 422 when it is a different event, and nothing is produced for it. When it is the same event written differently, it is answered as a replay and nothing is produced either. Canonicalisation is what makes the second half work: without it, a harmless difference in how a client writes the JSON would look like a reused key.

The mechanism I think is behind it: the API parses the body first, so anything that disappears in `JSON.parse` (whitespace, escapes, `10.0` vs `10`) is gone before the hash. The canonical form then removes key order and Unicode form, and the normalisation of `occurred_at` and of the event_id removes time zone, sub-millisecond digits and letter case. What is left (array order, types, null vs missing, other values, other event_ids) changes the hash. I also think there is one hole: a number above 2^53 is rounded by `JSON.parse` before anything else happens, so two different numbers in the text become the same value, the same hash, and B is answered as a replay of A although the contract calls it a different event.

## Predictions (written before the run)

One pass: 170 pairs/s for 60 s = 10,200 pairs = 20,400 requests. 17 cases round robin: 10,200 / 17 = **600 pairs per case**. 10 cases are "equal" under the contract (same, keyorder, whitespace, numform, escape, unicode, tzoffset, submilli, idcase, extra), 7 are "different" (payload, arrayorder, strnum, nullfield, bignum, headerkey, race).

**IDEM on:**

1. **Equal cases**: all 600 pairs `replayed` in each of the 10 cases (6,000), 600 Kafka records and 600 rows per case. In `unicode` the stored name is A's (NFC): `b_stored` = 0.
2. **payload, arrayorder, strnum, nullfield, headerkey**: all 600 pairs `rejected` (422) in each (3,000), 600 Kafka records and 600 rows per case, `b_stored` = 0. For headerkey, `kafka_b` = 0: B's event_id never reaches Kafka.
3. **bignum**: the contract says 422, but I predict **600 `replayed`**. 9007199254740993 is 2^53 + 1, which a double cannot hold; `JSON.parse` gives 2^53 = 9007199254740992 for both bodies, so the canonical form and the hash are identical. Kafka 600, rows 600, and the stored value is 9007199254740992 (`b_stored` = 0). The client that sent B gets a 202 and believes its event was stored.
4. **race**: `a_won` + `b_won` = 600, no `both_accepted`, no `in_progress`. One of the two creates the key with `SET NX`; the other finds it `inflight` with another hash and gets 422 (the fingerprint is checked before the state). Kafka 600, rows 600, `b_stored` = `b_won`. I do not know the split. I guess A wins more often because it is put on the wire first, but nothing in the design makes it so.
5. **API totals per pass**: `new` = 10,200 (every A, and the race winner), `replayed` = 10 x 600 + 600 (bignum) = **6,600**, `payload_mismatch` = 5 x 600 + 600 (race) = **3,600** = `http422`, `in_progress` = 0, `fail_*` = 0. Kafka records = rows = **10,200**. Sink duplicates = conflicts = **0**.
6. **Latency**: B is answered after one Redis call and no Kafka write; A waits for the Kafka ack with acks=all and up to `BATCH_MAX_WAIT_MS` (5 ms) of batching. So the p50 of step b should be clearly lower than step a, I guess at least 3 times lower (around 1 to 2 ms against 5 ms or more; not measured before for this route mix).

**IDEM off** (the API checks nothing, the sink decides):

7. Every pair `accepted_again` (race: `both_accepted`): 600 per case. Kafka records = 2 x 10,200 = **20,400**, 2 per pair in every case.
8. **Rows** = 600 per case, except headerkey with **1,200** (two event_ids per pair): 10,200 + 600 = **10,800** rows.
9. **Sink duplicates** = every B with A's event_id: 16 cases x 600 = **9,600** (all except headerkey). **Conflicts** = the duplicates whose canonical hash differs: payload, arrayorder, strnum, nullfield, race = 5 x 600 = **3,000**. The equal cases give 0 conflicts (the sink uses the same canonical function as the API), and bignum gives 0 too (its B was already rounded by the API's `JSON.parse` before it was produced).
10. **Which body was stored**: in the sequential cases A is acked before B is sent, both have the same key (same partition), and a sink reads one partition in order, so A's row is committed first: `b_stored` = 0 for unicode, payload, arrayorder, strnum, nullfield and bignum. headerkey: `b_stored` = 600 (B is its own row). race: some split, as in 4.
11. **idcase splits across partitions**: A's Kafka key is the lower-case id, B's the upper-case one. Different bytes hash to an independent partition; with 6 partitions they land on different ones with probability 5/6, so `kafka_split` ≈ 600 x 5/6 = **500** (roughly 470 to 530). Every other case: `kafka_split` = 0. The row is still one (Postgres `uuid`), the duplicate is still counted, and it is not a conflict. I am least sure about how the sink counts this one: if it compares event_ids as text anywhere, the upper-case copy might be counted differently (not verified).
12. **Latency**: step b about the same as step a (both produce).

What I expect NOT to change in any pass: dropped iterations, `a_failed`, `other`, `in_progress`, 409, 400, 503, `fail_open` / `fail_closed` (all 0), and rows never above one per event_id.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | ingest-api `node --env-file=.env dist/main.js` pinned to CPUs 0,6, restarted per pass. acks=all, idempotent producer, key = event_id, `IDEM_ENABLED` = true or false, `IDEM_TTL_S=600`, `IDEM_FAILURE_POLICY=closed`, Redis `redis://localhost:6379/0` directly. 3 consumer-sinks pinned to 1, 7, 1 with `SINK_DEDUP=true`, 500-row chunks, fresh group per pass. Kafka 3 brokers on 2,8,3,9. Postgres, Redis and monitoring on 5,11. |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`, one tenant (`c6-t1`). k6 `constant-arrival-rate` 170 pairs/s for 60 s through `loadtests/k6/runner.sh`, pinned to 4,10. A pair = A then B with the same key (race: both at once). 17 cases round robin. |
| Matrix            | 2 variants (IDEM on / off) x 3 repeats = 6 passes of 60 s, order flipped every other repeat. Fresh RUN_ID, topic and group per pass. About 15 min. No probe runs. |
| Dashboard         | [C6 - Key reuse with different payload.json](../../../../infra/observability/dashboards/stage-3/C6%20-%20Key%20reuse%20with%20different%20payload.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. For each pass, `run.sh` creates a fresh topic, starts the 3 sinks in a new group and the API with the pass's `IDEM_ENABLED`, waits until the API uses Redis (IDEM on), snapshots every counter and runs k6.
2. After k6 it waits for lag 0, snapshots again, stops the API and the sinks, dumps every Kafka key of the topic partition by partition and counts them per case, and counts the rows per case in Postgres (and the rows that hold B's content where that is visible).
3. Headline numbers per case and variant: the outcome of B (replayed / rejected / accepted again / race winner), Kafka records, rows, `b_stored`, `kafka_split`. Per variant: API results, sink duplicates and conflicts, step a vs step b latency from Prometheus. Each is reported as the median and range of the 3 repeats; the outcome counts should not vary at all between repeats.
4. Criteria for discarding a pass, decided now: dropped iterations > 0; status other than `ok` (k6 failed, drain timeout, `KAFKA_DUMP_SHORT`); `a_failed` or `other` > 0; `idem_fail` > 0; any response other than 202 and 422 (`http_other` > 0, except a 409 that is itself a finding about the race); k6 CPU above ~70 %. A case that breaks the contract (an equal case not replayed, a different case not rejected) is NOT a reason to discard: it is the finding.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
