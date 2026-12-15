# C5 Learnings: failure policies for a dependency that is only an optimisation

Every dependency a service calls can fail, and the service has to decide in advance what a request does when it does: wait, refuse, or carry on without it. That decision is the **failure policy** of the dependency. For the ingest-api, Redis is a special kind of dependency. It holds the idempotency keys, so it saves Kafka and sink work, but correctness does not depend on it: the sink's primary key `(tenant_id, event_id)` stops a second row in any case. So the API can choose between two honest policies. **Fail open**: carry on without dedup, accept the request, and let the sink absorb the duplicates. **Fail closed**: refuse the request with 503 until Redis is back. What one request does when Redis is in trouble:

1. The request is authenticated and validated. The API computes the key `idem:<tenant>:<event_id>` and the hash of the canonical event.
2. It asks the idempotency **circuit breaker** first. If the breaker is open (Redis failed several times in a row recently), the API does not call Redis at all and goes straight to step 5.
3. Otherwise it runs the `acquire` Lua script. If Redis answers, everything is normal: new -> produce -> `complete` (mark done) -> 202; a copy of a done key -> 202 replayed, nothing produced.
4. If the call fails it counts a Redis error and a failure on the breaker. A call fails either **fast** (the client is disconnected and has no offline queue, so the command is rejected at once) or **slowly** (the connection is up but the reply does not come within `REDIS_COMMAND_TIMEOUT_MS`, 50 ms). After `IDEM_BREAKER_FAILURES` (5) failures in a row the breaker opens.
5. The policy decides. `open`: produce the event without a key and return 202 (counted as `fail_open`); nothing is written to Redis, so a later copy of this event will look new. `closed`: return 503 with `Retry-After` (counted as `fail_closed` and as a 503 with reason `idempotency_unavailable`); nothing is produced.
6. While the breaker is open, every `IDEM_BREAKER_COOLDOWN_MS` (2 s) exactly one request is let through as a probe (half-open). If it succeeds the breaker closes and the API uses Redis again; if it fails the breaker opens for another cooldown.
7. Anything a fault took away from Redis (flushed keys, keys of a Redis that restarted empty, keys never written while the API was failing open) is gone for good. The next copy of those events is produced again, and only the sink stops it.

See also: `notebook/stage-3/learning/idempotency/3. dedup-stores-redis-vs-postgres.md`, `notebook/stage-3/learning/retries-and-dead-letters/1. transient-vs-permanent-failures.md`, `notebook/stage-3/learning/delivery-semantics/2. why-duplicates-are-inevitable-two-generals.md`, `docs/adr/0003-dedup-placement.md`, `docs/adr/0004-redis-vs-postgres-idempotency.md`, and C4's `Learnings.md` for the other way a key disappears (its TTL). Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Fail open vs fail closed.** Two answers to "the dependency is down, what now?". Fail open keeps the service available and gives up what the dependency provided (here: dedup at the API). Fail closed keeps what the dependency provided and gives up availability. Neither is right in general. The question is what breaks if the dependency's job is not done. Here, a missing dedup costs extra Kafka records and sink work, but no wrong data, because the sink is authoritative. A missing auth check, on the other hand, would mean letting strangers in, and there only fail closed makes sense.

**Correctness dependency vs optimisation dependency.** A correctness dependency is one whose absence makes the result wrong (Postgres for the sink: without it nothing is stored). An optimisation dependency is one whose absence makes the system slower or more expensive but still correct (Redis for the API). This label is what makes fail open acceptable for Redis.

**Duplicate vs loss.** A duplicate is one event that exists twice somewhere on its path: two records in Kafka, two reads by a consumer. A loss is an event the client was told was accepted (202) that never got stored. Fail open can create duplicates but never loss. Fail closed creates neither, but it hands the problem back to the client: a 503 is only safe if the client really retries, and with the same event_id.

**Client retry and retry lag.** A client that did not get an answer (timeout) or got a 503 sends the same request again after some time: the retry lag. A retry only finds its key if the key is still in Redis and the API can reach Redis when the retry arrives. So the duplicates a fault causes depend on two times: how long the fault lasts, and how far back the retries reach (the retry lag). Events sent during the last retry lag before a key loss, and every event accepted without a key, have their next copy produced again.

**Circuit breaker.** A small state machine in front of a dependency: closed (calls go through), open (calls are refused at once without trying), half-open (one probe call after a cooldown decides). Its job is to stop a dead dependency from costing every request a timeout. Here it means that during a long Redis problem, only about 5 requests at the start plus one probe every 2 s actually call Redis; all the others are answered by the policy at once. The side effect is that the API also notices recovery late: up to one cooldown (2 s) after Redis is healthy again.

**Command timeout vs disconnection.** Two very different failures. When Redis is gone, the TCP connection breaks and the client knows it at once; with `enableOfflineQueue: false` a command is rejected immediately instead of waiting in a queue for a reconnect. When Redis (or the network) is only slow, the connection looks fine and the client can only wait: each call costs the full `REDIS_COMMAND_TIMEOUT_MS` before it is declared failed. Slowness below the timeout is not a failure at all: every call just takes longer.

**Reconnect backoff.** After a disconnection the Redis client (ioredis) retries the connection with a growing delay (100 ms, 200 ms, ... capped at 2 s here). So after Redis is back, the API may need up to one more backoff step to notice, and then the breaker its probe.

**Redis as a cache (no persistence).** `ep-redis` runs with `appendonly no` and `save ""`: nothing is written to disk. A restart is the same as a `FLUSHALL`: it comes back empty. That is a deliberate choice (the sink is the durable layer), and it means a Redis crash always loses the whole dedup window, not only the time it was down.

**`FLUSHALL`.** A Redis command that deletes every key in every database at once. Redis stays up and answers normally, so nothing in the API fails and no policy is involved: the keys are simply absent.

**Toxiproxy and the latency toxic.** Toxiproxy is a TCP proxy that sits between a client and a server (`localhost:16379` -> `redis:6379`) and can be told over its HTTP API to misbehave. A `latency` toxic delays every chunk of data on one direction by a fixed time. On the `downstream` direction (server -> client) it delays every Redis reply: each round trip gets that much longer, but the proxy does not slow down throughput (it is a delay, not a bandwidth limit). The proxy itself adds a small cost even with no toxic, which is why every cell uses it.

**Little's law.** Requests in flight = arrival rate x time each request spends in the system. If Redis adds 40 ms to each request at 1000 req/s, about 40 more requests are in flight at any moment. It is a quick check that a latency change is real and not a measuring error.

## Signals and what they mean

- `ep_idem_requests_total{result}` (counter): how the API resolved each request. `new` and `replayed` mean Redis answered. `fail_open` and `fail_closed` mean the API could not use Redis (an error, a timeout or an open breaker) and applied the policy. `in_progress` should be near 0 when copies arrive seconds apart.
- `ep_idem_redis_errors_total{op}` (counter): calls that really reached the Redis client and failed. With a breaker it stays small even during a long outage, because most requests never call Redis. A small value here next to a large `fail_open` is normal, not a contradiction.
- `ep_idem_redis_latency_seconds{op,ok}` (histogram): how long one Lua script took. `ok=false` at about 50 ms means timeouts; near 0 means fast failures.
- `ep_idem_complete_failures_total{reason}` (counter): events already produced whose key could not be marked done. `lost_ownership`: the inflight key was gone (flushed). `error`: Redis failed right after the Kafka ack. Each one becomes a duplicate at its next copy.
- `ep_idem_redis_connected` (gauge, 0/1) and `ep_idem_breaker_state` (gauge, 0 closed, 1 open, 2 half-open): the live view the API has of Redis. Gauges: read the value, do not take a difference.
- `ep_http_503_total{reason}` (counter): `idempotency_unavailable` is the closed policy at work. Any other reason (`kafka_unavailable`, `overloaded`) means something else broke.
- `ep_kafka_messages_acked_total` (API) vs `ep_sink_rows_inserted_total` (sinks): records produced vs rows stored. The gap is duplicates.
- `ep_sink_duplicates_total{cause}` (counter): copies the sink found already stored. This is the cost of every lost or unreachable key, paid in Kafka and Postgres.
- `redis_db_keys`, `redis_up` (redis-exporter): the keys present and whether Redis answers. A flush shows as keys dropping to 0 with `redis_up` still 1; a kill as `redis_up` 0 and keys back at 0.
- k6 `resp_202` / `resp_503` and the `Idempotent-Replayed` header: what the client saw. A client cannot tell "answered from Redis" from "accepted and produced again" by the status code, only by the header.
- Cumulative vs instantaneous: every `_total` is cumulative (take a difference over a window); the two idempotency gauges, `redis_db_keys` and `redis_up` are instantaneous.

## Pitfalls

- **Breaker hides the errors.** Judging a Redis outage by `ep_idem_redis_errors_total` alone makes it look tiny. Count outcomes (`fail_open`, `fail_closed`) instead.
- **Recovery is not the moment Redis is back.** The API needs a reconnect (backoff up to 2 s) and a successful half-open probe (up to 2 s). The real unavailability is longer than the fault itself.
- **A refused request is not a lost event, and a 202 is not a stored row yet.** With fail closed, a 503 moves the job to the client. If the client never retries, the event is missing, but the system never claimed to have it. The audit has to compare stored rows with what got a 202, not with what was sent.
- **Fail closed does not prevent duplicates after the fault.** A Redis that comes back empty (kill, flush) has lost the keys of everything accepted before the fault. If a retry of those events arrives after recovery, it is produced again under either policy. Whether closed shows duplicates depends on whether the outage is longer than the retry lag.
- **`FLUSHALL` and a Redis restart touch more than the experiment.** Every database of the shared Redis is emptied, including keys of other runs and of the e2e tests.
- **Docker restart policy.** `restart: unless-stopped` normally treats `docker kill` as a manual stop, but if Docker restarts Redis by itself the outage is shorter than planned. The run has to check that.
- **Toxiproxy state survives a crashed script.** A latency toxic left on the proxy silently slows every later test. It must be removed in the exit path and checked before every cell.
- **The k6 `window` tag is approximate.** It is based on the time since k6 started, while the fault is timed from the API's first request. The server-side snapshots are the exact split; the tag is good enough for latency panels.
- **k6 series linger.** k6 series are not marked stale after a pass, so the last value of a counter rate can stay on a panel for minutes into the next cell.
