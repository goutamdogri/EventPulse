# R7 Learnings: stale configuration, invalidation and the staleness bound

Every ingest node keeps a cached copy of each tenant's config, including its rate limit, so it does not ask Postgres
on every request. A copy can be out of date. When an admin lowers a tenant's limit (say, during an incident, because
that tenant is flooding the system), the change is only real once every node has dropped its old copy. Until then the
old, higher limit is still enforced. The question this experiment asks: **how long can that take, and what decides
it?**

EventPulse has two ways for a copy to go away:

1. **Invalidation (push)**. The admin write commits the change and an outbox row in the same transaction. The outbox
   relay publishes the row to the `config.changed` topic. Every node has its own consumer group, reads the message,
   and deletes the entry from its L1 and from L2. The next request reloads the new config. This is fast, but it is
   a chain of four parts, and any of them can be slow or broken.
2. **TTL (pull)**. Every entry expires after a fixed time (5 min by default, ±20 % jitter), whatever happens. This is
   slow, but it always works: a safety net.

The real staleness is whichever comes first. With invalidation working, it is milliseconds. With invalidation lost,
it is up to TTL × (1 + jitter). That second number is the **staleness bound** the system can honestly promise.

See also: [R6 Learnings](../R6/Learnings.md) (the cache itself), [R2](../R2/Learnings.md) (why a tenant's limit
matters for isolation), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Cache invalidation

Removing (or updating) a cached entry when the source changes. It is the opposite of waiting for expiry. Push-based
invalidation is fast but fragile: the message can be delayed, lost, or arrive at one node and not another.

### Transactional outbox

The change and the "something changed" record are written in one database transaction, so either both exist or
neither does. A separate relay publishes the records. This guarantees the message is eventually sent. It does not
guarantee *when*: if the relay is stopped, the message just waits in the table.

### Delayed vs lost

- **Delayed**: the message is still on its way. It arrives once the relay, Kafka or the consumer recovers. Staleness
  = the delay, if that is shorter than the TTL.
- **Lost**: the message never arrives. That happens when a consumer misses it (a gap while disconnected, a bug, a
  consumer turned off). Only the TTL ends the staleness.

A node cannot tell a delayed message from no message: if nothing new was produced, its consumer looks perfectly
caught up.

### TTL as the staleness bound

If invalidation can fail, the TTL is the longest any node can be wrong. With jitter, an entry lives up to TTL × (1 + j)
= 6 min with the defaults. A change made at a random time waits on average about one TTL for the entry in force to
expire. A shorter TTL gives a smaller bound, but more reloads (more Postgres queries, more R6-style waves).

### Per-node staleness

Each node has its own L1 and its own consumer, so each becomes correct at its own moment. With invalidation, the
nodes switch within milliseconds of each other. With TTL only, each switches when its own entry (or the shared L2
entry) expires.

### Version guard

Every config change bumps `tenants.config_version`, and invalidation records the new version. A reload that read an
older version, for example one that started just before the change, is not cached. Without this, a slow load could
put the old config back after the invalidation and make staleness last a whole extra TTL.

### Gap detection

Each node checks whether its consumer is at the end of the topic. If it was not caught up for more than 30 s, it
drops its whole L1, because it may have missed messages. This catches a consumer that was disconnected. It does not
catch a relay that stopped publishing: there is nothing to be behind on.

### Effect on isolation

A tenant's limit protects everyone else (R2). While the old limit is in force, the tenant keeps getting (old − new)
× staleness extra requests through. At 500 req/s against a new limit of 100/s, that is 400 extra per second, roughly
the load the incident fix was meant to stop.

## Signals and what they mean

- **Staleness per node (k6)**: the time from the admin commit to the last response that still used the old limit.
  It is the headline number, measured from the client's side.
- **First 429 after the change**: when the new limit actually starts refusing. It is usually a little after the
  staleness ends, once the bucket (now capped at 100) runs dry.
- **Excess admitted**: 202s after the change minus what the new limit allows. This is the cost of the staleness, in
  requests.
- **Invalidation lag (server)**: commit → applied, measured on the node from the message's timestamp. It should agree
  with the k6 staleness for `on` and `delayed`.
- **Invalidation events, cfg loads**: which mechanism ended the staleness: an event, or a TTL reload.
- **Caught up gauge**: stays 1 while the relay is frozen. It shows why the node cannot notice a late message.
- **Outbox backlog**: the message waiting in Postgres while the relay is frozen.

## Pitfalls

- **Telling old from new.** Success responses do not carry the limit itself, only `RateLimit-Remaining`. A burst-100
  bucket can never report more than 100, so "> 100 remaining" means the old limit was used. Right after a change the
  shared bucket may hold up to 1000 tokens. The new config clamps it to 100 on its first call, so the first new
  response already reports ≤ 100.
- **The TTL is shortened.** 300 s would make one lost run 6 min long. 30 s and 10 s show the same rule (staleness ≤
  TTL × 1.2) in seconds.
- **The change time comes from the client.** The PUT's return time includes the admin API's own response time (a few
  ms). The server-side lag histogram uses the commit timestamp.
- **Freezing the relay freezes everyone.** Every config change of the whole pipeline waits behind it. Other services'
  caches are stale for the same 20 s.
- **Thaw alignment.** The relay is resumed by a timer started before k6, so the real pause after the change is about
  `DELAY` ± 1 s. The script records the real value (`relay_paused_ms`).
