# R1 Learnings: rate limiting algorithms

A rate limiter answers one question for every request: "has this tenant used up its allowance?" The allowance is
a rate (how many per second it may send on average), and sometimes also a burst (how many it may send at once
after being quiet). The four classic algorithms keep different state to answer the question. That state decides
three things: how close they get to the real limit, how much Redis work and memory each check costs, and what kind
of burst they let through. In EventPulse the state lives in Redis, so that every ingest node sees the same count. One
Lua script per check does the read-and-update atomically (no other command can run in the middle of a script).

The cycle of one check:

1. A request arrives. The API knows the tenant (cached API key lookup) and its limits (`rate_per_s`, `burst`).
2. The node sends one `EVALSHA` to Redis with the tenant's key and the limits.
3. Inside the script, Redis reads the current time (`TIME`), reads the tenant's state, decides allow or deny, and
   writes the new state (only when something changed).
4. The answer comes back: allowed, or denied with a `Retry-After`. Denied requests get a 429 before their body is
   read.
5. The state expires on its own when the tenant goes quiet (`PEXPIRE`), so idle tenants cost no memory.

See also: [the limiter design](../../../../docs/design/limiter.md), [ADR 0014](../../../../docs/adr/0014-limiter-algorithm-and-placement.md),
[HTTP status semantics](../../../stage-1/learning/nodeAndNest/4.%20http-status-semantics.md) (429 and `Retry-After`),
and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Fixed window counter

Time is cut into windows of fixed length (here 1 s, starting on wall-clock seconds). There is one counter per
window: allow if `count + cost <= limit`, then add `cost`. The counter of a past window is never read again.

- Why it matters: it is the cheapest one (one `GET`, plus an `INCRBY` when it allows). But it only limits what
  happens *inside* one window. Nothing stops a tenant from using the whole limit at the end of window N and the
  whole limit again at the start of window N+1.
- The number: in the worst case **2 x limit** in a span much shorter than a second. Example with limit 50: 50
  requests at 0.999 s and 50 at 1.001 s are all allowed, so 100 requests in 2 ms.

### Sliding window counter

It keeps the counters of the current and the previous window and *estimates* how many requests the last full
second held. It assumes the previous window's requests were spread evenly:
`estimate = prev x (time left in the current window / window) + current`. Example: 400 ms into a window, with 50 in
the previous window and 10 so far in this one, the estimate is 50 x 0.6 + 10 = 40.

- Why it matters: it costs about the same as the fixed window (one `MGET` of two counters) but removes most of the
  boundary effect.
- The weakness: the "spread evenly" assumption. If the previous window's requests all came in its first half, the
  estimate still counts them as if half of them were still inside the last second. It can be too strict or too
  loose, depending on where the previous traffic really was.

### Sliding log

It stores one entry per admitted request (a Redis sorted set, score = time). For every check it deletes entries
older than one window (`ZREMRANGEBYSCORE`), counts the rest (`ZCARD`), and adds new entries when it allows.

- Why it matters: it is exact. In any 1 s span it never allows more than `limit`. It is the reference the other
  algorithms are compared with.
- The cost: memory grows with the limit, because a busy tenant keeps up to `limit` entries. The work per check also
  grows with the number of entries removed. In EventPulse it exists only as a reference (ADR 0014), not for
  production.

### Token bucket

Every tenant has a bucket of up to `burst` tokens. Tokens are added at `rate_per_s`, never above `burst`. A request
spends `cost` tokens if there are enough. The state is just two numbers: tokens left and the time of the last
update. The refill is computed when a request comes, so there is no timer.

- Why it matters: it is the only one of the four whose two parameters are the two limits tenants actually have.
  It allows a planned burst after a quiet period, then the sustained rate.
- The number: in any span of length T it allows at most **`burst + rate x T`**. With burst 50 and rate 50/s that
  is 100 in one second after a quiet period, then 50/s. This looks like the fixed window's worst case, but here it is
  configured and bounded, not an accident of where the window edge falls.

### Ideal admitted count

To compare "accuracy" I need a reference: how many requests *should* have been allowed for the same arrivals. There
are two references, because the two kinds of limit mean different things. One is a perfect sliding log (never more
than `limit` in any 1 s). The other is a perfect token bucket (`burst + rate x T`). A fixed window that admits
exactly as much as the token bucket is not "accurate". It is wrong in a different way: it lets the burst through
without anyone having decided to.

### Redis `TIME` vs client clocks

All four scripts take the time from Redis itself (`redis.call('TIME')`), not from the API node. Every node then
agrees on which window it is, and a node with a wrong clock cannot refill a bucket early. A consequence for
measuring: whoever *measures* the requests (the bench, k6) uses its own clock. A request sent at 0.999 s by the
client can reach Redis at 1.000 s. Near a window edge, the measurement and the limiter can disagree by the network
delay.

### Commands inside a script

Redis counts the commands a Lua script runs as separate commands in `INFO commandstats` (`hmget`, `hset`, ...),
plus the `evalsha` itself and `time`. So "commands per request" counts the real work inside the script, not only
the one round trip from the node. Network round trips per request stay at one for all four algorithms.

### Redis memory of small vs large sorted sets

Redis stores a small sorted set in a compact format (listpack: all entries packed in one block) and converts it to
a skiplist plus a hash table once it passes `zset-max-listpack-entries` (128 by default). The compact form costs
tens of bytes per entry. The converted form costs roughly a hundred bytes per entry (pointers for the skiplist
levels, a hash table entry). So the sliding log's memory per tenant does not grow in a straight line: there is a
jump around 128 entries.

### Square-wave traffic and where the burst lands

A square wave here means 1 s of traffic at a high rate, then 1 s of nothing, repeated. Where the "on" second starts
relative to the limiter's window edges changes what a window-based algorithm does. If a burst starts exactly on an
edge, it fills one window. If it starts in the middle of a window, its first half lands in one window and its
second half in the next, and each window has a full limit to give. The token bucket does not care where the edges
are, because it has none.

## Signals and what they mean

- **Admitted vs refused per tenant**: what the client sees (202 vs 429). Per burst, it says how much of a burst got
  through. It is a count (cumulative): I take differences over a run, never single values.
- **Max admitted by one tenant in any 1 s**: the accuracy signal. It needs the time of every single decision, so
  only a tool that records each request can compute it. Prometheus scrapes once a second and only sees sums.
- **Limit-check duration (histogram)**: time from "request arrived" to "decided", including the cached lookups. Its
  `disabled` outcome (limiter off) is the floor. The difference to the other outcomes is what the limiter adds.
  Histograms are cumulative bucket counters, and quantiles are estimated from the buckets: a value below the lowest
  bucket (0.1 ms) shows as that bucket edge.
- **Script duration (histogram)**: one `EVALSHA` round trip as the node sees it. It contains the network, Redis
  queueing and the script itself, and they cannot be told apart from here.
- **Redis commands per second, by command**: cumulative counters from `INFO commandstats`, through redis_exporter.
  Each algorithm has its own set of commands (its fingerprint), which tells me which algorithm Redis was really
  running.
- **Redis CPU (user + system)**: cumulative seconds. Its rate is the share of one core, and 1.0 means the
  command-executing thread is full.
- **Memory per tenant (`MEMORY USAGE` of the tenant's keys)**: bytes of one key with its overhead. An instant value.
  It is only meaningful while the tenant is busy, because idle keys expire.
- **Limiter decisions by source**: `redis` means the algorithm decided. `local` or `failopen` means the failure
  policy decided because Redis was slow or down, and those decisions do not belong to the algorithm under test.
- **Schedule lag (bench) and dropped iterations (k6)**: the generator could not send on time. The traffic then no
  longer has the shape I planned, and the accuracy numbers describe some other pattern.

## Pitfalls

- **Comparing totals instead of shapes.** Over a long run, a fixed window and a token bucket can admit the same
  total. The difference is *when* they admit, so the max-in-1-s signal matters more than the total.
- **The burst position decides the result for window algorithms.** An aligned burst hides the fixed window's 2x
  effect completely. A run that does not control where bursts land measures luck.
- **Client clock vs Redis clock.** Near the edges, the bench or k6 can record a request a millisecond earlier than
  Redis decided it. That inflates the "max in 1 s" of exact algorithms a little.
- **Leftover state between runs.** A bucket that is not full or a window that has not expired yet changes the first
  burst of the next run. Keys must expire (a few seconds) or the tenants must be fresh.
- **Fallback decisions hide in the totals.** If Redis is slow, the failure policy decides locally. The run then
  compares the policy, not the algorithm.
- **Other Redis traffic.** The same Redis also handles idempotency keys and usage counters. Commands per request
  measured on the whole server include them. Only a run where nothing else touches Redis gives the clean
  per-algorithm number.
- **Cardinality of the tenant label.** Per-tenant metrics are only safe for a small set of tenants. The ingest API
  folds tenants beyond `TENANT_LABEL_MAX` into `__other__`.
- **Tail latency on one node.** With one event loop, a slow event loop shows up as limiter latency. Event-loop lag
  has to stay low for the latency comparison to be about Redis.
