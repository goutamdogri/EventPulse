# R2 Learnings: noisy neighbors and tenant isolation

In a multi-tenant system, all tenants share the same machines: the API's event loop, the Kafka producer's queue, the
partitions, the consumers, Redis. A **noisy neighbor** is one tenant whose load makes the service worse for the
others. It does not have to be malicious. A bug in a client's retry loop is enough. **Isolation** is the set of
mechanisms that keep one tenant's load from turning into everyone's latency. A request-rate limiter is one such
mechanism. It caps how many requests a tenant gets through per second, so it only protects against harm that grows
with the request count.

How one tenant's flood spreads, step by step:

1. The flood's requests reach the same node and the same event loop as everyone else's. Every request costs some CPU,
   even one that is refused.
2. Without a limit, every flood request is parsed, validated, written to Redis (idempotency) and put into the
   producer's queue. The other tenants' events wait in the same queue, in the same batches, behind it.
3. The producer sends the batches to Kafka. Events are keyed by tenant, so all of the flood tenant's events land on
   one partition. That partition grows much faster than the others.
4. The consumers (processor, sink) read partition by partition. If one partition receives more than its consumer can
   process, its **lag** grows. Every tenant that hashes to that partition waits too.
5. With a limit, step 2 ends early for the flood: a 429 is decided before the body is read. What is left is the cost
   of receiving and refusing, plus the few events the limit allows.

See also: [the isolation design](../../../../docs/design/isolation.md), [R1 Learnings](../R1/Learnings.md) (how the token
bucket decides), [HTTP status semantics](../../../stage-1/learning/nodeAndNest/4.%20http-status-semantics.md), and
[Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Shared resources and what bounds each one

A tenant can hurt others through any resource it shares with them. For each resource, the question is which
mechanism bounds one tenant's share:

- **API CPU per request**: the rate limit (decided before the body is read).
- **In-flight requests on a node**: the per-tenant bulkhead (`max_inflight`, a 429 when a tenant already has that many
  requests in progress).
- **Bytes per request**: the payload cap (`max_payload_bytes`, 413).
- **Bytes per second**: nothing directly. 200 requests/s x 4 KB is within both limits, but it is 800 KB/s.
- **Number of distinct keys** (event types, which become window state in the processor): nothing in the API. The
  processor only has a per-partition maximum on its state.

R2's last two variants test exactly these gaps: load that stays within the request rate.

### Rate limit as isolation

A token bucket per tenant means a flooding tenant gets `rate` events per second through (plus its burst once). The
rest get 429. Seen from the shared pipeline, a flood at 50x its limit then looks like a tenant at its limit. The cost
that does not go away is the rejection itself: accepting the TCP connection, parsing the HTTP headers, looking up the
key and limits in the cache, one Redis round trip, and writing the 429.

### Rejection cost

A refused request is cheaper than an accepted one, but it is not free. Step 7 measured the denial path itself (the
middleware only, without the HTTP stack) at a p99 of about 0.016 ms. The full HTTP request around it costs much more:
socket reads, header parsing, the response. At 1000 refusals per second, that adds up to a visible share of one
core. This matters because a node that spends its CPU on refusals has less CPU for everyone else.

### Hot partition

Kafka keeps order per partition and assigns a message to a partition by hashing its key. EventPulse keys events by
tenant, so one tenant always lands on one partition. That keeps a tenant's events in order, but it also means one
tenant's traffic cannot be spread out. A tenant at 1000 events/s puts all 1000/s on one partition, which one consumer
instance has to handle. Other tenants that hash to the same partition share its delay.

### Consumer lag

Lag = the last offset written to a partition minus the offset the consumer group has committed. It counts how many
messages are waiting. Lag grows when messages arrive faster than the consumer processes them, and shrinks when the
consumer is faster. A lag that grows during a flood and drains afterwards shows the consumer's maximum throughput:
`drain rate = consumer throughput - arrival rate`.

### Shared producer batches

The ingest node collects events from all tenants into batches before it sends them to Kafka, and an HTTP request is
answered only after Kafka acknowledged its batch (`acks=all`). So the tenants are not isolated *inside* a batch. If a
flood makes the batches bigger or more frequent, every tenant's acknowledgement time changes together. This is why
all normal tenants' p99 move as one line.

### Key cardinality and window state

The processor keeps one state entry per (tenant, event type, window). With windows of 1 min, 1 h and 5 min sliding
every 1 min, one event touches 1 + 1 + 5 = 7 window entries. A tenant that sends a new event type on every request
creates 7 new entries per request. An entry lives until its window fires, which for the 1 h window can be up to an
hour. At 200 requests/s for 60 s that is 12 000 types, and so up to 84 000 entries. The memory and the per-batch
work grow with the number of entries, not with the request rate.

### Within-rate abuse

"Within its rate" means the limiter never says no. A payload of 3.6 KB instead of ~150 B is about 24x the bytes per
request. That shows up in producer bytes, broker disk, and the sink's insert size, but not in requests per second.
The same goes for cardinality: one request with a new type costs the API what any request costs, and the processor
much more.

### Open-loop latency

The normal tenants send at a fixed rate whatever the response time is (an open model). This matters for isolation:
in a closed model a slow server would slow the clients down, and they would send less and hide the problem. With an
open model, the latency includes any queueing a slow server causes.

## Signals and what they mean

- **Normal tenants' p99 in the flood window vs the pre window of the same run**: the direct measure of harm. A ratio
  is more robust than an absolute value, because this host's absolute p99 moves a lot from run to run.
- **429s per tenant**: should be zero for normal tenants. For the flood tenant, 429s are the limit working.
- **Admitted per second of the flood tenant**: should settle at its limit. Above it means the limit is not applied.
- **API CPU (process CPU seconds, cumulative)**: its rate is the share of a core. The difference between flood-on and
  baseline is the rejection cost. The difference between flood-off and flood-on is what the limit saved.
- **Redis CPU**: limiter scripts for refused requests (flood-on) vs idempotency writes for accepted ones (flood-off).
- **Messages per partition (end offset, cumulative)**: the growth of one partition vs the others shows a hot key.
- **Consumer lag (instant gauge)**: waiting messages per partition. The peak and how fast it drains matter more than
  the average.
- **Producer queue share of the top tenant (instant gauge, 0-1)**: how much of the node's outgoing queue belongs to
  one tenant. Near 1 means one tenant decides everyone's batch timing.
- **Producer bytes sent (cumulative)**: the bytes side, which the payload variant is about.
- **Processor state entries (instant gauge)**: live window entries. The cardinality variant should move it, and the
  other variants should not.
- **Event-loop lag**: when it grows, the node itself is saturated, and everything on it gets slower.

## Pitfalls

- **Absolute p99 on a shared dev host moves a lot.** Step 7 saw the same baseline at 76 ms and 234 ms. Compare the
  windows of one run, and the variants of one repeat. Never compare single numbers across days.
- **A fresh node's first seconds are slow** (Kafka connections, partition metadata, JIT warm-up). The pre window and a
  short rest before the run keep that out of the flood window.
- **Leftovers between runs.** Lag from a flood-off run that has not drained yet makes the next run's consumers look
  slow. Window state from a cardinality run stays for up to an hour and shows up in later runs' state gauges.
- **The generator can be the bottleneck.** 1200 requests/s from k6 is light, but dropped iterations would mean the
  flood was not what I planned.
- **Fallback decisions.** If Redis is slow during the flood, the failure policy decides locally, and that is a
  different experiment.
- **The limiter's protection ends at the request.** Bytes and key cardinality pass through it: a quiet dashboard row 1
  does not mean the pipeline is fine.
- **Hash collisions between tenants.** A normal tenant that shares the flood tenant's partition suffers downstream
  more than the others. It is worth checking which partition each tenant hashes to before blaming randomness.
