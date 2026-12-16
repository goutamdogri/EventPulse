# R5 Learnings: hot keys, the Redis op ceiling and token leasing

All of a tenant's rate limiting lives in **one Redis key**, its token bucket `rl:tb:{tenant}`. Every node, for every
request of that tenant, runs a small script on that one key. That is what makes the limit exact: one place, one
atomic update. It is also what makes it a **hot key**. However many ingest nodes I add, all of that tenant's checks
go to one key on one Redis, and they are processed one at a time.

**Leasing** is the classic way around this. Instead of asking Redis for every request, a node takes a **block** of
tokens (say 100) in one call and spends them locally, with no Redis call, until they run out. Redis sees one call
per block instead of one per request. The price is accuracy: tokens sitting on a node are invisible to the other
nodes. If the node dies holding them, or does not use them in time, they are gone until the bucket refills.

How a lease limiter decides one request (EventPulse's `lease.ts`):

1. The local balance has a token: allowed, with no Redis call.
2. The last lease came back short and the bucket refills at time X: denied locally until X (no Redis call). At X,
   one call for a whole block.
3. Otherwise, one `lease.lua` call takes min(block, available) from the shared bucket. Only one call is in flight per
   tenant per node, and other requests wait for it.
4. Leased tokens not spent within `LEASE_TTL_MS` are dropped. They are never returned.

See also: [R1 Learnings](../R1/Learnings.md) (the algorithms), [ADR 0015](../../../../docs/adr/0015-redis-vs-in-process-limiter.md) (the lease
bounds), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Hot key

A key that gets a far larger share of the traffic than the others. In a single Redis, every key shares the same
single thread, so a hot key is no slower than spread keys: the limit is the whole instance's command rate. In a
Redis **Cluster**, keys are split across shards by hash slot, and one key always lives on one shard. Adding shards
then helps every tenant except the hot one, which stays capped at one shard's rate. "Hot key" is really a scaling
problem: it is the part that does not get faster when I add machines.

### The Redis op ceiling

Redis runs commands on one thread, so its throughput is about 1 / (time per command). A small Lua script does a few
reads and writes, which is about 10-20 µs of work, so the ceiling is somewhere around 50 000-100 000 scripts per
second. Network round trips limit a single client long before that. Many clients, or **pipelining** (sending many
commands without waiting for each answer), get close to the ceiling. It is a ceiling for decisions per second for
one tenant, and for all tenants together on one instance.

### Token leasing (two-level limiting)

The shared bucket stays the source of truth, and each node keeps a small local bucket filled from it in blocks.
Redis calls fall to about (tokens admitted) / (block size). Denials can also be local, because a node that knows the
bucket is empty does not need to ask again until it has refilled. Accuracy now depends on where tokens sit:
- In the shared bucket: visible to everyone.
- On a node: only that node can spend them.
- Expired or on a dead node: lost.

### Over-admission vs under-admission

- **Over-admission**: more requests allowed than the limit. With leasing it can only happen inside a short window:
  every token still came out of the bucket, but a node can spend a block it took just before the window started. The
  bound is: in any interval T, allowed ≤ rate × T + burst + nodes × block.
- **Under-admission**: fewer allowed than the limit, because tokens were taken out of the bucket and never spent.
  This happens when a node holds a block it does not use, when tokens expire, or when the node dies. With leasing, a
  saturated tenant under-admits a little all the time: blocks sitting on nodes, and the bucket waiting to collect a
  whole block before the next lease.

### Accuracy as a number

For a tenant that sends more than its limit, starting from a full bucket, the exact answer is easy: admitted =
burst + rate × T. The difference between admitted and that number, in tokens and in %, is the accuracy error of a
limiter. It should be about 0 for the direct token bucket. For a lease limiter it should be a few blocks below 0.

### Failure of a node holding state

A stateless node can die without changing any decision. A node holding leased tokens takes them with it, and nothing
gives them back (there is no "return the lease" on a crash). The tenant gets fewer requests until the bucket has
refilled that amount. With a block of 500 and a limit of 1000/s, that is at most half a second's worth of traffic.

## Signals and what they mean

- **Limiter Redis calls per second**: the load the limiter puts on Redis. Direct = every request. Lease ≈ admitted /
  block.
- **All Redis commands per second (redis_exporter)**: what Redis actually serves, from every client. Idempotency and
  usage counters also use Redis, so the limiter's saving is only part of it.
- **Redis CPU**: the real cost. Fewer commands should mean less CPU.
- **Admitted per second**: should stay at the limit in every variant. A lease variant reaches it in clumps of a block.
- **Lease calls by outcome**: full blocks vs partial vs empty. Many partial or empty calls mean nodes keep asking a
  nearly-empty bucket.
- **Tokens leased vs expired**: leased should equal admitted. Expired tokens are tokens lost to the TTL.
- **Accuracy error (admitted − ideal)**: the headline number for "what did leasing cost".
- **Re-sent requests (part C)**: proof that the dead node's traffic really moved to the survivor, so the offered load
  did not drop.

## Pitfalls

- **A benchmark inside the Redis container shares Redis' CPU.** `redis-benchmark` running next to Redis takes some
  of its CPU, so the ceiling it shows is a lower bound.
- **Spread keys are not free either.** 100 000 random keys means more memory and colder caches than one key. If
  "spread" turns out slower than "hot", that is the reason, not anything about hotness.
- **Total vs limiter Redis load.** A 100x cut in limiter calls is not a 100x cut for Redis when other features make
  about two calls per admitted request.
- **Start and end of a run.** A fresh bucket (full) and the tokens left on the nodes at the end both move the
  accuracy number. The ideal assumes a full bucket at the start, so the gap before each run must be at least
  burst / rate.
- **Retrying the dead node's requests.** Without the re-send, the offered rate would drop to 1200/s at the kill.
  Admitted would drop with it, and the drop would look like lost tokens.
- **Single repeat at small effects.** A block of 500 tokens is 1.2 % of a 41 000-token run. Run-to-run noise of a few
  hundred tokens can hide it, which is why there are three repeats.
