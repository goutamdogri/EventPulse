# R3 Learnings: Redis failover and limiter failure policies

The ingest API depends on Redis for every request: the rate limiter's bucket and the idempotency key both live
there. Redis is a single process, so it will fail at some point: a crash, a kill, a host going away. Two questions
follow. First, how quickly does a replacement take over (failover)? Second, what does the API do in the meantime
(the failure policy)? The policy is a trade-off between availability (keep accepting) and protection (keep limiting).
Each option has a cost, which R3 measures in requests.

What happens when the primary dies, step by step:

1. The primary disappears. Commands sent to it time out or fail on a closed connection.
2. The node's limiter gives each call at most 5 ms. After a few failures its breaker opens, and requests stop asking
   Redis at all. The **failure policy** now decides every request: allow (open), refuse with 503 (closed), or use a
   per-node in-memory bucket (local).
3. Each Sentinel sends a PING to the primary and waits. After `down-after-milliseconds` (3000 ms here) without an
   answer, it marks the primary *subjectively down*. When a quorum of Sentinels (2 of 3) agree, it becomes
   *objectively down*.
4. The Sentinels elect a leader among themselves. The leader picks the replica and promotes it (`REPLICAOF NO ONE`),
   then announces the new primary.
5. The node's Redis clients ask the Sentinels again, get the new address and reconnect. The breaker's next probe
   (once a second) succeeds and closes it, and decisions come from Redis again.
6. When the old primary comes back, the Sentinels turn it into a replica of the new one. It throws away its data and
   copies the new primary's dataset (a full resync).

See also: [ADR 0016](../../../../docs/adr/0016-limiter-failure-policy.md),
[failure policy](../../../../docs/failure-policy.md), [R1 Learnings](../R1/Learnings.md) (how the token bucket
refills), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Primary, replica, asynchronous replication

The primary takes all writes. The replica receives a stream of the same writes and applies them, but the primary
does not wait for the replica before it answers the client. So the replica is always slightly behind (on one host:
microseconds to milliseconds). When the primary is killed, writes it acknowledged but had not yet sent are lost. For
a token bucket, a lost write means the replica's bucket has a few more tokens than the dead primary had.

### Sentinel

Sentinel is a small process that watches a primary and its replicas and performs the failover. Three of them run, so
that one Sentinel's network trouble cannot trigger a failover on its own (quorum = 2). The settings that set the
timing are `down-after-milliseconds` (3000 ms: how long the primary must be silent) and `failover-timeout` (10 s: how
long a failover may take before it is retried). The total failover time is about down-after + the election + the
promotion, so with these settings it should be a little over 3 s. A *forced* failover (`SENTINEL FAILOVER`) skips the
3 s of detection, which is why step 6's 1.1 s is shorter than a real crash.

### Kill vs graceful failover

`docker kill` sends SIGKILL: the process stops instantly and sends nothing more. A graceful failover first stops
writes and lets the replica catch up. A kill is the worst case for detection (the full down-after) and for lost
writes.

### Failure policies

- **open**: allow every request while Redis is unreachable. Ingest stays fully available, but there is no limit, so
  one tenant can take the whole node.
- **closed**: refuse every request with 503 and `Retry-After` (never 429, because the tenant did nothing wrong).
  Nobody can exceed a limit, but nobody gets in either: Redis becomes a hard dependency.
- **local**: each node keeps an in-memory token bucket per tenant, with `rate / nodes` and `burst / nodes`. Ingest stays
  available and tenants are still limited, approximately. The local state is thrown away as soon as Redis answers.

### Timeout budget and circuit breaker

A **timeout budget** is the longest a request waits for a dependency (5 ms for the limiter, 50 ms for the
idempotency store's commands). A **circuit breaker** counts failures. After enough of them it "opens" and stops
calling the dependency, so requests do not pay the timeout over and over. Every probe interval (1 s) it lets one call
through (half-open). If that call succeeds, it closes again. While it is open, the time to recovery depends on the
probe interval, not only on when Redis came back.

### The second burst after recovery

A token bucket in Redis refills according to time: when a request arrives, the script adds `rate x elapsed` tokens
(up to `burst`). During the outage, the decisions are made elsewhere (locally, or nowhere under open), so Redis
records no spending. When the limiter is back on Redis, the bucket has refilled to a full burst. Under `local` the
tenant already got a burst from the fresh local bucket, so it gets **two bursts** for one outage. This is not caused
by the promotion losing state. It happens because the refill continues while the spending happens somewhere else.

### Idempotency fail-open

The idempotency store is a separate Redis dependency of ingest, with its own policy (default: open, i.e. accept the
event without a duplicate check). During the outage, a client retry can therefore produce a duplicate event in Kafka.
The sink's key (tenant, event id) still removes it at the end, but the processor may count it once more.

### Time to normal

There are several "normals": when Sentinel names a new primary; when the node's limiter makes decisions from Redis
again; when the accepted rate is back at the limit; when the good tenant's latency is back. They are not the same
moment, and the gap between them is the cost of each layer (client reconnect, breaker probe).

## Signals and what they mean

- **Responses per tenant and status**: availability. 503 means the API refused because of the failure policy (closed)
  or a hard dependency failed. 429 means the limiter worked.
- **Admitted per second of the over-limit tenant**: it should sit at the limit. A plateau above it during the outage
  is over-admission (open). A spike right after recovery is the second burst.
- **Limiter decisions by source**: cumulative counters. Their gap in `redis` is the outage as the limiter saw it. Under
  closed there are no decisions in the gap, only fallbacks.
- **Breaker state (instant)**: 0 closed, 1 half-open, 2 open.
- **Fallbacks by reason**: timeout (paid the 5 ms), conn (connection refused or closed), breaker_open (did not even
  ask). In a good outage, a few timeouts are followed by many breaker_open.
- **Redis role per node**: which node is master. Exactly one should be master at any time, apart from the few
  seconds with none.
- **Client ready per Redis client**: each client reconnects on its own, so they may recover at different times.
- **Idempotency fail_open**: events accepted without a dedup check.
- **Replicas connected**: must be 1 before a kill, otherwise the kill is a real outage with nothing to promote.
- **Exact times (the 0.25 s timeline)**: Prometheus scrapes once a second, which is too coarse to time a 3-5 s event to
  better than ±1 s.

## Pitfalls

- **Killing a primary without a synced replica.** If the previous run's restarted node is still resyncing, there is
  nobody to promote, and the "failover" becomes a long outage. Wait for the replica link to be up.
- **Services still pointing at :6379.** Standalone clients do not follow Sentinel. After a failover they talk to a
  dead node or a read-only replica, until the primary is moved back.
- **The node count setting.** With `LIMITER_EXPECTED_NODES` larger than the real node count, the local bucket is too
  strict, and with a smaller one it is too loose. With one node it must be 1.
- **Prometheus resolution.** A 1 s scrape of a 4 s outage gives three or four points. Exact times come from a finer
  local poll, and the poll itself must stay cheap so it does not disturb the node.
- **Leftover primaries.** After an odd number of failovers, ep-redis is a replica. A later experiment that assumes
  :6379 is writable fails in strange ways unless the primary was moved back.
- **Lost writes vs refill.** An extra burst after a failover is easy to blame on replication. The refill during the
  outage explains a full burst, while lost writes explain only a few milliseconds' worth.
