# C7 Learnings: concurrent identical requests

When a client does not get an answer in time, it sends the same request again, and a client with several threads, a load balancer that retries, or a user who double-clicks can send it several times at the same moment. The API then has to decide, for requests that arrive together, which one does the work and what the others are told. EventPulse does this with an idempotency key in Redis that has two states: `inflight` while the first request is producing the event, and `done` once Kafka has acknowledged it. The interesting part is not the normal case but the edge: what happens to the key when the request holding it dies.

The cycle of one key (from `packages/idempotency/src/idempotency.ts`):

1. A request arrives. The API computes the key (`idem:<tenant>:<Idempotency-Key header, or the event_id>`) and a sha256 of the canonical event.
2. It runs one Lua script in Redis: `SET key inflight:<hash>:<owner>:<startedMs> NX EX <inflight TTL>`, and if the key already exists, return its value.
3. If the SET worked, this request is the **winner**: it produces the event to Kafka and waits for the ack.
4. After the ack it replaces the value with `done:<hash>:<event_id>` (only if the value is still its own inflight) with the long TTL (the dedup window), and answers 202.
5. Every other request with the same key and the same hash is a **loser**: if the value is `inflight` it gets 409 with `Retry-After`, if it is `done` it gets 202 with `Idempotent-Replayed: true` and the original event_id. Nothing is produced for a loser.
6. If the winner's produce fails, it deletes its inflight value, so the client's retry is a fresh first attempt.
7. If the winner dies after step 2 and before step 4, nobody deletes or completes the key. It stays `inflight` until its TTL runs out. Until then every retry gets 409. After that the key is absent, the next retry becomes a new winner and produces the event again.

See also: `notebook/stage-3/learning/idempotency/1. idempotency-fundamentals.md`, `2. idempotency-key-design.md`, `3. dedup-stores-redis-vs-postgres.md`, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Atomic check-and-set (SET NX)

"Is the key free? If yes, take it" has to be one step. If it were two steps (GET, then SET), two requests could both see "free" between the two calls and both produce. `SET ... NX` ("only if Not eXists") does both in one command, and Redis runs commands (and whole Lua scripts) one at a time on one thread, so there is no moment in between where another request can slip in. This is why exactly one of many simultaneous requests can win, however close together they arrive. The guarantee holds only while all requests use the same Redis; with a failover to a replica that had not yet received the key, two winners are possible again (not part of C7).

### The three answers a loser can get

- **409 Conflict + Retry-After**: the key is inflight. The winner has not finished, so the API does not know the result yet. The client should come back later (`Retry-After: 1` second here). A 409 is not an error of the client and not a failure of the API; it is "not yet".
- **202 replayed**: the key is done. The API answers from Redis with the original event_id, as if the request had been the first. This is the ideal answer for a retry, because the client cannot tell it apart from success.
- **422**: same key, different hash: a different event reusing the key (C6). Not expected in C7, because all requests of one key are byte-for-byte identical.

Which of 409 and replay a loser gets depends only on timing: did its SET NX run before or after the winner's step 4? The winner's window is roughly: batch wait (up to `BATCH_MAX_WAIT_MS` = 5 ms) + the Kafka round trip with acks=all (the leader waits for the in-sync replicas) + one more Redis call. Losers that arrive inside this window get 409, later ones get the replay.

### One event loop handles the whole burst

The API is a single Node.js process: one thread runs all JavaScript. When 50 requests arrive at once, they are parsed, validated and hashed one after another. Each takes a fraction of a millisecond of CPU, so the last request of a burst reaches Redis a few milliseconds after the first. The order in which they reach Redis is the order of the event loop, not the order the client sent them. Event-loop lag (how late a timer fires) shows how long this queue is.

### The inflight TTL: why an abandoned key needs its own short lifetime

A key has two lifetimes: `IDEM_TTL_S` (default 3600 s) for `done`, which is the dedup window, and `IDEM_INFLIGHT_TTL_S` (default 30 s) for `inflight`, which only exists so a dead winner cannot block its key forever. If both were the same, a crash would lock that key out for an hour: every retry gets 409 for an hour, and the client probably gives up and the event is lost from its point of view.

It cannot be too short either. If the inflight TTL ends while the winner is still waiting for Kafka (a slow produce), a second request becomes a new winner and produces a second copy, and the first winner's step 4 then fails because the value is no longer its own (counted as `lost_ownership`). That is why the API refuses to start unless `IDEM_INFLIGHT_TTL_S x 1000 > KAFKA_SEND_TIMEOUT_MS` (5000 ms): an inflight must outlive the longest produce. So the TTL is a trade-off: longer = safer against a slow winner, shorter = a crash blocks the key for less time.

The time a key stays blocked after a crash is not the time since the crash but the time since the winner took the key: `blocked until = startedMs + inflight TTL`. Since a winner dies a few milliseconds after taking the key, this is almost the whole TTL.

### Crash between produce and complete: the gap layer 1 cannot close

`api:after-produce-before-complete` is the worst moment to die: the event is in Kafka, but the key still says `inflight`. After the TTL, the client's retry is a new winner and produces the event a second time. The API layer (layer 1) cannot prevent this, because nothing recorded that the produce succeeded. The sink's primary key `(tenant_id, event_id)` (layer 2) catches the second copy: `INSERT ... ON CONFLICT DO NOTHING` stores nothing and counts a duplicate. So the guarantee for storage is still "one row", but for Kafka it is "at least once". `docs/api-contract.md` documents this gap.

A crash also cuts every request that was in flight in that process, not only the winner's. Losers that already got their 409 saw nothing unusual. Losers that were still being processed see a broken connection (no HTTP status at all), and from the client's side that looks exactly like a timeout: it does not know whether anything happened.

### SIGKILL as a crash

The fault injector sends SIGKILL to its own process: no shutdown hooks, no flushing, no `finally` blocks. This is the closest a test gets to a power cut or an OOM kill of one process. A graceful stop (SIGTERM) would let the API finish in-flight requests and would hide the gap.

### Producer batches and what is in Kafka at the kill

The API collects events for up to 5 ms (`BATCH_MAX_WAIT_MS`) and sends them as one batch, with one batch in flight at a time (`BATCH_MAX_IN_FLIGHT=1`). All requests of a batch get their ack together. The first one whose code continues after the ack hits the crash point and kills the process, so the other winners of that same batch are also in Kafka but never marked done. Winners in the next batch were not yet sent. So the number of events that are in Kafka at the kill is about the size of the first batch, not 1.

## Signals and what they mean

- **`ep_idem_requests_total{result}`** (counter, per API process): every request's idempotency decision. `new` = winners, `in_progress` = 409s, `replayed` = answered from Redis, `disabled` = IDEM off, `fail_open` / `fail_closed` = Redis did not answer. It restarts from zero with the process, so after a crash the counts of the dead process are only in Prometheus, not in the new process.
- **`ep_idem_inflight_age_seconds`** (histogram, added for C7): for every 409, how old the inflight value was (now minus `startedMs`). Healthy: milliseconds, the length of a winner's produce. After a crash: it grows with the wall clock and stops at the TTL. A value above the TTL is impossible (the key would have expired).
- **`ep_idem_complete_failures_total{reason}`** (counter): events produced but not marked done. `lost_ownership` means the inflight expired before the winner finished (the TTL was too short for that produce). A crash does not show here, because the process is dead before it can count anything.
- **`ep_kafka_messages_acked_total`** (counter): events Kafka acknowledged. One per burst means the idempotency worked; one per request means it was off.
- **`ep_sink_duplicates_total`** (counter, per sink): copies the sink found already stored. It shows how many duplicates got past layer 1.
- **Records per event_id in Kafka**: 1 = produced once. 2 for a crash key = produced before the kill and again after the TTL.
- **Rows per event_id in Postgres**: must always be 1, in every case. This is the real guarantee.
- **PTTL of a key** (Redis, milliseconds left): for a stuck inflight key, how long it will still block its key.
- **HTTP status 0 in k6**: no HTTP answer at all (connection reset or refused). Different from a 5xx: the server never got to answer.
- **Event-loop lag**: how far behind the API's one thread is. High lag in a burst spreads the 50 SET NX calls out in time.
- **k6 dropped iterations**: bursts that could not start on time. Any value above 0 means fewer bursts than planned.

Cumulative: all `_total` counters and histogram buckets (take differences over a window). Instantaneous: PTTL, event-loop lag, Redis key counts.

## Pitfalls

- **k6 sends at most 6 requests at a time per host in `http.batch` by default** (`batchPerHost`). Without raising it, a "burst" of 50 is really 9 small waves, and most losers would get a replay instead of a 409. The burst is only as simultaneous as the generator and the network make it; 50 requests on 50 connections still leave over a few hundred microseconds.
- **New connections**: the first burst of a VU opens 50 TCP connections, later bursts reuse them. The very first bursts of a pass can look different.
- **One API process**: "exactly one winner" here is tested on one process with one Redis. With several API processes it still holds (they share Redis), but this experiment does not show it.
- **CPU queueing bends the split**: if the API's CPUs are busy, requests wait in the event loop longer, and the 409 / replay split measures the queue, not the winner's produce time. The CPU and event-loop panels decide whether a pass is clean.
- **The crash kills the losers too**: in a crash trial the "what do the losers get" answer includes requests that were never processed at all. Those get no status, not a 409.
- **API counters reset at the crash**: the restarted process starts at zero. Compare per-process numbers only within one process; use Prometheus `increase()` across the restart.
- **The kill time is measured from outside** (the script polls the pid every 20 ms), so the time from the kill to recovery has an error of about +-20 ms, small next to a 10 s TTL.
- **Retry interval**: a stuck key is seen as recovered only at the next poll after it expired, so the measured recovery is up to one poll interval (250 ms) late.
- **k6 series are not marked stale** after a run: the last value of a k6 metric can linger in Grafana for minutes.
- **The inflight TTL is bounded from below by the send timeout**: 10 s is the smallest TTL the API accepts with the default 5 s send timeout. A shorter TTL would need a shorter send timeout, which changes the produce path too.
