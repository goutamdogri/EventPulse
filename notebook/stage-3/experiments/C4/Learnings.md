# C4 Learnings: dedup windows and why the sink is authoritative

A dedup window is the length of time a system remembers that it has seen an event. Inside that time, a copy is recognised and stopped. After it, the memory is gone and the copy looks exactly like a new event. EventPulse has two dedup layers with very different memories. The ingest-api keeps a Redis key per event for `IDEM_TTL_S` seconds (a finite window). The sink keeps the primary key `(tenant_id, event_id)` in Postgres forever (an unbounded window). C1 replayed inside the window. C4 is about what happens on the other side of it. The life of one dedup key and of a late copy:

1. The first request for event X arrives. The API claims the key `idem:<tenant>:<event_id>` with `SET NX` and a short inflight TTL (30 s), produces the record to Kafka and waits for the ack.
2. After the ack the API replaces the value with `done:<hash>:<event_id>` and sets the TTL to `IDEM_TTL_S`. The window of X starts now: at the ack, not when the request arrived.
3. Any copy of X that arrives before the TTL runs out finds the done key. The API returns the original 202 with `Idempotent-Replayed: true` and produces nothing. A replay does not refresh the TTL (the `SET NX` fails and nothing else touches the key), so the window does not slide.
4. When the TTL runs out, Redis treats the key as gone. It may still be in memory for a moment, but no command will return it.
5. A late copy of X now gets `SET NX` to succeed. The API thinks X is new: it produces a second record to Kafka (a new offset), sets a fresh done key with a fresh TTL, and returns a plain 202.
6. The sink reads the second record and runs `INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING`. The row already exists, so 0 rows are inserted. The sink counts it as a `redelivered` duplicate (new offset, old key).
7. Everything between step 5 and step 6 has already happened once more: the Kafka write on 3 replicas, the sink's read and parse, the index probe and the transaction. Anything that reads the topic and counts records, instead of looking at the stored rows, has seen X twice.

See also: `notebook/stage-3/learning/idempotency/1. idempotency-fundamentals.md`, `2. idempotency-key-design.md`, `3. dedup-stores-redis-vs-postgres.md`, `notebook/stage-3/learning/delivery-semantics/2. why-duplicates-are-inevitable-two-generals.md`, `4. idempotent-producer-vs-idempotent-consumer.md`, and C1's `Learnings.md` for the two-layer path of a copy inside the window. Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**TTL (time to live).** A number of seconds after which Redis deletes a key by itself. It is set together with the value (`SET key value EX 300`). It is what makes the API's dedup store clean itself without a cleanup job. It is also what makes it forget.

**Window horizon vs replay horizon.** The window horizon is how far back the API remembers (`IDEM_TTL_S`). The replay horizon is how late a copy can realistically arrive: seconds for a client retry after a timeout, minutes for a retry with exponential backoff, hours or days for an operator who re-sends a batch after a bug fix, or a producer that buffered events while offline. Only copies with a replay horizon shorter than the window are stopped at the API. Everything else is stopped (or not) by the next layer.

**Sizing a window: memory against time.** Every key inside the window costs memory. ADR 0004 measured about 276 bytes per done key, so the memory is roughly `276 B x events per second x IDEM_TTL_S`. At 1000 events/s: a 300 s window holds 300,000 keys, about 83 MB; the default 1 h window holds 3.6 million keys, about 1 GB, which is the `maxmemory` of the stack; a 24 h window would need about 24 GB. So a window cannot be made "long enough for every replay". It is a trade between memory and the share of copies stopped early.

**What the window clock is tied to.** The TTL is set when the key becomes done (after the Kafka ack), and is never extended by later copies. So the age of a copy is "time since the first copy was acknowledged", not "time since the last copy was seen". A client that keeps retrying every minute does not keep its key alive.

**Expiry in Redis: lazy and active.** Redis removes an expired key in two ways. Lazy: when any command touches the key, Redis checks its TTL first and deletes it if it ran out, so an expired key is never returned. Active: about 10 times a second (`hz 10`) a background cycle samples keys that have a TTL and deletes the expired ones, and it repeats quickly if many of the sampled keys were expired. The active cycle only affects when memory is freed and when `dbsize` goes down. Correctness at the API depends only on the lazy check.

**Eviction is not expiry.** With an eviction policy (for example `allkeys-lru`), Redis also deletes keys when it is out of memory, before their TTL. To the API an evicted key looks the same as an expired one: the next copy is accepted as new. The stack uses `noeviction`, so a full Redis refuses new keys loudly instead, and the only way a key disappears is its TTL.

**Authoritative layer.** The layer whose answer is the truth when the layers disagree. Here the API says "new" for a late copy and the sink says "already stored". The sink is authoritative because its key has no window: a row stays until it is deleted, so it remembers every event that was ever stored. The API layer is an optimisation that saves work for the copies it catches.

**Counting before the sink.** Any component that sits between Kafka and the stored rows and counts records (a Stage 4 stream processor computing events per minute, a metrics consumer, a second sink without a unique key) sees every record in the topic. A late copy is a real record with its own offset. Unless that component dedups by `event_id` itself, with a window at least as long as the replay horizon, it counts the event twice. Exactly-once storage does not give exactly-once processing upstream of the storage.

## Signals and what they mean

- **`ep_idem_requests_total{result}`** (API, cumulative counter, take differences). `new` = the key was absent, the event was produced. `replayed` = a done key was found, nothing was produced. For a copy of a stored event, `new` is the signal that the window has passed. `in_progress` (another request holds the inflight key) and `fail_open` (Redis failed and the request went through without dedup) are noise sources that would look like an early expiry.
- **`Idempotent-Replayed` response header** (client side). The status code is 202 in both cases, so the header is the only way the client can tell "stopped" from "accepted again".
- **`ep_kafka_messages_acked_total`** and the topic's log-end offsets (cumulative). Every acked record during a replay is a copy that got past the API.
- **Topic bytes** (from the broker's log dirs, all replicas). The storage cost of the late copies: one copy of each record on each of the 3 replicas.
- **`ep_consumer_messages_consumed_total`** (sink, cumulative, resets when a sink restarts). Records read before dedup. It is the closest thing in Stage 3 to what a stream processor in front of the sink would count.
- **`ep_sink_rows_inserted_total`** vs **`ep_sink_rows_attempted_total`** (cumulative). Attempted minus inserted = rows absorbed by `ON CONFLICT`. Inserted must not move for a copy.
- **`ep_sink_duplicates_total{cause}`** (cumulative). `redelivered` = a new offset with a key already stored, the cause a late API copy produces. `reprocessed` = an offset already stored (restart, rebalance, reset), not expected in C4.
- **`redis_db_keys`** (gauge) and **`redis_expired_keys_total`** (cumulative). Keys appearing and disappearing. The gauge counts every key in the database, including keys of other experiments, so only its changes mean something.
- **`redis_memory_used_bytes`** (gauge). Memory held by the window; drops when the keys expire.
- **`redis_evicted_keys_total`** (cumulative). Must be 0. Any eviction breaks the link between "missing key" and "expired key".
- **SCAN count of the run's keys** (instantaneous). The number of keys of one RUN_ID still alive. Because SCAN never returns an expired key, 0 means every key of the run is logically gone, even if Redis has not freed them yet.

## Pitfalls

- **The window starts at the ack, not at the request.** If I time a replay from the request of the first pass, I am off by the produce latency (milliseconds here, but seconds if Kafka is slow). A safety margin on both sides of the edge avoids testing exactly at the boundary.
- **A replay does not refresh the key.** If I expected a sliding window, an in-window replay would seem to "extend" the key and the expired pass would surprise me.
- **A late copy re-arms the window.** After the expired copy is accepted, it writes a fresh key. A copy right after that is stopped again. The key now says "first seen at the late copy", which is not true for the event.
- **`dbsize` and memory lag behind the logical expiry** because of the active-expiry sampling. Use the API's `new` vs `replayed` and the SCAN count for the decision, and use memory only for the cost.
- **Other keys in Redis.** C1 uses a 1 h TTL; if it ran in the last hour, its keys are still in `db0` and change the level of the key and memory panels. Read the steps, not the absolute level.
- **Fail-open and evictions look like expiry.** A Redis error or an eviction during an in-window pass lets copies through for a reason that has nothing to do with the TTL. Those counters must be 0 for a pass to count.
- **The status code hides everything.** A client that only looks at 202 cannot know whether its copy was a duplicate. Counting the header next to the server counter checks both sides.
- **Counting the gap.** The double count before the sink is only visible if I compare a pre-dedup count (records read, records in the topic) with the stored rows. Looking only at the rows says "all fine", which is true for storage and misleading for anything upstream.
- **Measuring Redis disturbs it slightly.** SCAN over a few hundred thousand keys is cheap but not free, so it runs only between passes, never while k6 is sending.
