# C1 Learnings: replay and dedup at two layers

A replay is sending events that the system has already seen. It happens all the time in a real pipeline. A client retries after a timeout, and the first request may well have worked. An operator re-sends a day of data after a bug fix. A consumer restarts and reads from its last committed offset, which is behind what it had already written. Kafka gives at-least-once delivery, so the system has to make copies harmless instead of trying to never get them. EventPulse does this in two places: at the entry (the ingest-api checks a Redis key before it produces) and at the sink (Postgres refuses a second row with the same key). The path of one copy:

1. The client sends `POST /v1/events` with an `event_id` (and maybe an `Idempotency-Key` header).
2. The API builds the dedup key from the tenant and the Idempotency-Key, or from the event_id when there is no header. It runs one Redis script that either claims the key (the request is new) or finds it already claimed or completed.
3. If the key is already completed, the API returns the original answer (202 plus `Idempotent-Replayed: true`) and produces nothing. The copy stops here.
4. If the request is new, the API produces the record to Kafka (acks=all), marks the key completed, and returns 202.
5. A consumer-sink reads a chunk of records and inserts them with `ON CONFLICT (tenant_id, event_id) DO NOTHING`. A copy that got past the API (or a record read a second time) inserts 0 rows here. The copy stops here.
6. The sink commits the offset only after the insert is done. A crash or an offset reset before that commit means the same records are read and inserted again, and step 5 absorbs them.

See also: `notebook/stage-3/learning/idempotency/1. idempotency-fundamentals.md`, `2. idempotency-key-design.md`, `3. dedup-stores-redis-vs-postgres.md`, `notebook/stage-3/learning/delivery-semantics/2. why-duplicates-are-inevitable-two-generals.md`, `4. idempotent-producer-vs-idempotent-consumer.md`. Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Idempotent operation.** An operation that leaves the same state whether it is done once or many times. "Store event X" is idempotent only if the second store is a no-op. An `INSERT` without a unique key is not idempotent: every copy becomes a row.

**Dedup key.** The identity the system uses to say "this is the same event". Here it is `(tenant_id, event_id)` at the sink and `(tenant, Idempotency-Key or event_id)` at the API. The key must be chosen by the client and stay stable across retries. If the client generated a new event_id on each retry, no layer could tell the copies apart. That is why the C1 test builds event_id i from the index i and not from a random number.

**Dedup window (TTL).** Redis keeps a key only for `IDEM_TTL_S` (3600 s, 1 hour). Inside the window a replay is stopped at the API. After it, the API treats the event as new and the sink is the only defence. C1 stays inside the window: one repeat takes about 12 minutes. C4 is the experiment about what happens after the window.

**Idempotency state machine at the API.** A key goes from absent to `in_progress` (claimed, the produce is running, with a short TTL of `IDEM_INFLIGHT_TTL_S`=30 s) to `completed` (the original answer is stored). A second request that finds `in_progress` is told to retry. One that finds `completed` gets the stored answer. A request with the same key but a different body is `payload_mismatch`. The metric label `result` names the branch that was taken: `new`, `replayed`, `in_progress`, `payload_mismatch`, `fail_open`, `fail_closed`, `disabled`.

**Fail-open.** If Redis is down, the default policy (`IDEM_FAILURE_POLICY=open`) lets the request through without dedup. The request still succeeds, but its copy now reaches Kafka and only the sink can stop it. This is one reason the sink must be authoritative.

**ON CONFLICT DO NOTHING.** A Postgres insert that skips any row whose primary key already exists, without an error and without aborting the rest of the batch. Postgres still has to probe the unique index for every row, so a duplicate is not free: it costs an index lookup (and a lock check), but no heap write and no WAL record for the row.

**Consumer offset and offset reset.** A consumer group remembers, per partition, the offset of the next record to read (the committed offset). Moving it back to the earliest offset (`--to-earliest`) makes the group read the whole topic again. Kafka only allows this while the group has no live member (state `Empty`), so the consumers must be stopped first. A reset does not change the topic at all. The same records with the same offsets are delivered a second time.

**Reprocessed vs redelivered.** The sink keeps, per (group, topic, partition), the highest offset it has stored (`sink_offsets`). When a duplicate row shows up, the sink looks at its offset:
- offset at or below the stored maximum: the same record read again (crash, rebalance, offset reset). That is `reprocessed`.
- offset above the maximum: a new Kafka record carrying an old key (a client retry that got past the API, an API replay with dedup off). That is `redelivered`.

  Both are absorbed the same way. The label tells me where the copy came from.

**Content hash and conflicting duplicates.** The sink stores a SHA-256 of the canonical content (tenant, event_id, type, occurred_at, schema_version, payload). The hash leaves out `received_at`, which is the API's clock and different on every pass. If a duplicate key arrives with a different hash, the sink keeps the old row and counts a conflicting duplicate. A replay of exactly the same events should never produce one.

**Open-model load generator.** k6 `constant-arrival-rate` starts iterations at a fixed rate whatever the server does. If it runs out of virtual users it drops iterations instead of slowing down. In C1 every iteration index is one event, so a dropped iteration is an event that was not replayed. That makes the counts wrong, not only the latency.

## Signals and what they mean

- **`ep_idem_requests_total{result}`** (API, cumulative counter): one increase per request, split by the branch of the state machine. In a replay, `replayed` should grow by exactly the number of requests and `new` should not move. `payload_mismatch` or `in_progress` growing means the bodies differ or the passes overlap.
- **`ep_kafka_messages_acked_total`** (API, cumulative): records Kafka confirmed. It is the proof of whether a copy left the API. Next to it, the topic's log-end offsets give the same count from the broker side.
- **`ep_sink_rows_inserted_total` / `ep_sink_rows_attempted_total`** (sink, cumulative): attempted minus inserted is the number of duplicates absorbed. Inserted is the one that says whether storage changed.
- **`ep_sink_duplicates_total{cause}`** (sink, cumulative): duplicates by origin (reprocessed, redelivered, unknown). `unknown` means the sink could not read its stored offsets. It should stay at 0.
- **`ep_sink_reprocessed_messages_total`** (sink, cumulative): messages whose offset was already stored once, counted per message rather than per row. After a reset it should equal the number of records in the topic.
- **`ep_sink_conflicting_duplicates_total`** (sink, cumulative): same key, different content. Any non-zero value is a correctness alarm.
- **`ep_consumer_lag`** (sink, gauge): how far the group is behind the end of the log. It jumps to the size of the topic at a reset and falls back to 0 as the sink re-reads. The time it takes is the cost of a reset.
- **`ep_idem_redis_latency_seconds`** (API, histogram): the time of one Redis script. A new request pays for two (begin and complete), a replay for one.
- **`ep_consumer_db_write_seconds`** (sink, histogram): the time of one chunk insert. Comparing new rows with duplicates shows what `ON CONFLICT` costs.
- **Row count in Postgres** (instantaneous): the ground truth. Counters can reset with a process restart, the table cannot.

Counters reset to 0 when the process restarts, so a step that restarts the API or the sinks has to treat the "before" value as 0.

## Pitfalls

- **A replay that is not really the same event.** If `occurred_at` or the payload changed between passes, the API would see `payload_mismatch` and the sink would see conflicting duplicates. The test would then measure a different thing. The body of event i must come from i only.
- **Overlapping repeats.** If two runs share event_ids within the TTL, the second run's "first" pass is already a replay. Every repeat needs its own key space.
- **Stale progress rows.** The sink classifies a duplicate by comparing with `sink_offsets` of the same (group, topic, partition). Reusing a group name and topic name from an earlier run would make new records look reprocessed.
- **Counting during a moving pipeline.** Reading the counters before the lag is 0 undercounts the sink side. The audit is only meaningful after the drain.
- **Dropped iterations.** A dropped iteration means one event less in that pass, so the expected 200,000 cannot be reached exactly. Such a pass is not valid for the count, whatever its latency.
- **A rebalance inside a pass.** A consumer that leaves and rejoins during a pass re-reads its uncommitted chunk. That adds reprocessed duplicates that have nothing to do with the replay.
- **Fail-open hiding a problem.** A Redis error during an API replay lets copies through. The sink still absorbs them, so storage looks fine, but the API-side count is wrong. Redis errors must be 0 for the API numbers to mean anything.
- **k6 series linger.** k6 series are not marked stale after a run, so the last value stays on the graph for a few minutes and can look like it belongs to the next step.
