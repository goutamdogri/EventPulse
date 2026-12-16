# R6 Learnings: cache stampede, mass expiry and the defenses

A cache with a TTL has a weak moment: the instant an entry expires. Until the first reload finishes, every request
for that key misses, and in a plain cache-aside every miss does its own load. For a hot key at 1000 requests/s and a
load of 20 ms, that is about 20 identical queries at once, for one key, from one node. That is a **cache stampede**
(also called thundering herd or dog-piling). Each extra query also makes the database slower, so the load takes
longer and even more requests pile up behind it.

A second, quieter version happens with many keys. If keys were loaded at the same time with the same TTL, they also
expire at the same time. A deploy, a restart or a cache flush loads everything in the same second, and then every
TTL later the whole set expires together: **mass expiry**. No single key is hot, but the database gets a wave.

EventPulse's tenant-config cache (`cfg`) has four defenses, switchable for this experiment:

1. **Single-flight**: one load per key per process. Other requests for that key wait for the same promise.
2. **TTL jitter**: each entry gets TTL × (1 ± 20 %), so keys loaded together drift apart.
3. **Refresh-ahead (XFetch)**: a request near the expiry may start a background reload before the entry expires.
   Nobody waits.
4. **Cross-node lease**: when several nodes miss, one takes a short lease and loads. The others poll L2 for its
   result instead of loading too.

See also: [R7 Learnings](../R7/Learnings.md) (stale config and lost invalidation, the other half of caching), the cache's code in
`packages/cache/src/cache-aside.ts`, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Cache-aside with two levels

The application asks the cache first. On a miss, it loads from the source of truth (Postgres) and writes the result
back. Here there are two levels: L1, a small in-process LRU per node, and L2, the shared redis-cache. An L1 miss that
hits L2 costs a Redis round trip. A miss at both levels costs a Postgres query: an **origin load**.

### Stampede size

For one key: the requests that arrive during the load, rate × load time. 500 req/s per node × 20 ms ≈ 10 loads per
node. It grows with both the traffic and the load time, and the load time grows with the stampede itself
(connection-pool waits, database contention). That is why stampedes are self-amplifying.

### Single-flight (request coalescing)

The first miss starts the load and stores its promise. Every later miss for the same key, in the same process, waits
for that promise. Loads per expiry become one per node, whatever the traffic. It does nothing across nodes (each node
still loads once) or across keys (200 keys expiring together are still 200 loads).

### Jitter

A random spread of the TTL. It does not reduce the number of loads, only when they happen: a wave of 200 loads in
0.5 s becomes 200 loads over 4 s. That matters because databases and pools are limited per second, not per minute.

### Probabilistic early refresh (XFetch)

On each hit, refresh early if now − δ × β × ln(rand) ≥ expiry, where δ is how long the last load took and β is
aggressiveness (1 here). The closer the expiry, and the slower the load, the more likely a refresh. A hot key gets a
background refresh shortly before it expires, so it never actually misses. A cold key (few requests) usually expires
before anyone refreshes it.

### Cross-node lease

A short lock in Redis: "I am loading this key". The other nodes wait a little and read the result from L2. It turns
"one load per node" into "one load in total". The cost is a Redis round trip and a short wait for the losers. If the
winner dies, the lease expires (2 s) and someone else loads.

### Origin limits: concurrency, queue, pool

The cache allows at most 16 loads at once per node, each waiting at most 1 s for a slot, and the node's Postgres pool
for the cache has 4 connections. With more than 4 loads at once, the extra ones wait for a connection inside the load
time. These limits stop a stampede from becoming an outage, but they turn it into queueing delay for the requests
behind it.

### Stale-while-error

If a load fails or the origin is overloaded, an expired entry up to 15 min old is served instead of an error. That is
a different defense (for a failing database, not a slow one). In this experiment it should never trigger.

## Signals and what they mean

- **Origin loads per second**: one per Postgres query from the cache. Spikes every TTL. The spike height is the
  stampede plus the mass expiry.
- **Loads per wave**: the summary number. For one hot key, it says which defense worked: about 20 → 2 → 1 → 0.
- **Coalesced requests**: requests that single-flight saved from loading. They should match what naive sends minus
  one per node.
- **Refresh-ahead and lease waits**: only non-zero in `full`. They show which of its two extra defenses did the work.
- **Origin loads in flight / queued**: how close a wave came to the 16-slot limit.
- **Load duration p99**: 20 ms is the query alone. Anything above that is waiting for one of the 4 pool connections.
- **Slow requests (> 15 ms) and p99.9**: the requests that waited for a load. These are too few for p99 to show, so
  look further into the tail.
- **Postgres commits per second**: the database's own count. It includes background traffic from other services.

## Pitfalls

- **Short TTL as a stand-in.** The real TTL is 5 min. 10 s here just makes 5 expiries per minute. The stampede per
  expiry does not depend on the TTL, only on rate × load time.
- **The slow database is staged.** +20 ms per reply through Toxiproxy. A local Postgres answers in about 1 ms, so
  without the delay a stampede would be 1-2 loads, too small to tell variants apart.
- **Gauges sampled once a second.** Loads in flight and queue depth are point samples, so a 50 ms spike can be
  missed. The load counter and the load duration histogram miss nothing.
- **p99 hides waves.** Six waves of about 30 ms in 60 s touch about 0.1 % of requests. Use p99.9 and the slow count.
- **Every run must start cold.** L2 survives a node restart, so a warm L2 would make the first wave disappear. The
  script deletes `cfg:*` before each run.
- **Other caches.** The API-key cache could stampede too. Its TTL is set to 1 h here, so only `cfg` is measured.
