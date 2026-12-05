# ADR 0023: Client-side Redis sharding with the hash ring (two rings, three reshard strategies)

- **Status:** Accepted for Stage 6.
- **Date:** 2026-12-05
- **Author:** Goutam Dogri
- **Stage:** 6, requirement S6-F5 (step 5a)
- **Affects:** `packages/redis-ring` (new), `packages/redis` (`RedisRouter`, `routingKeyOf`, `scriptOn`),
  `packages/ratelimit` (limiters, lease source, per-node breaker), `packages/cache` (`routedL2`),
  `packages/config-invalidator` (`TenantCaches`), `services/ingest-api`, `services/query-api`,
  `services/rule-engine`, `tools/shard-migrator` (`ring` commands), [hash ring](../hashring.md)

## Context

Stage 5 kept every limiter bucket on one Redis (`ep-main`, Sentinel) and the config cache L2 on one `redis-cache`.
One node is a ceiling for limiter operations and a single failure domain for every tenant's limits. Stage 6 spreads
both over several nodes. Two questions: who decides which node holds a key, and what happens to the state of the keys
that change node when a node is added or removed.

## Decision 1: the client picks the node, with the ring of step 4

Options:

1. **Redis Cluster.** Server-side slots (16384), MOVED/ASK redirects, resharding by `MIGRATE` slot by slot. Real
   production option. But: the cluster needs at least 3 primaries (+ replicas) per keyspace, ioredis' cluster client
   changes the failure modes of the hot profile (redirect handling inside the 5 ms budget), Lua scripts must keep all
   keys in one slot (ours do, through `{tenant}`), and the placement logic is Redis', not something this project
   builds and measures (the PRD asks for the ring).
2. **A proxy** (twemproxy, Envoy redis filter). One more hop on the hot path (the limiter's budget is 5 ms) and one
   more process to run.
3. **Client-side ring (chosen).** Every process holds the same membership (versioned, `epoch` + fingerprint) and
   computes the owner locally: one murmur3 and a binary search (~110 ns), no redirect, no extra hop. The price: every
   process must apply a membership change, and between the first and the last one they disagree (membership skew,
   bounded by `RING_POLL_MS`; step 5b adds the `config.changed kind=ring` push in front of the poll).

**Routing key:** `routingKeyOf(redisKey)` = the `{tag}` content when there is one (Redis Cluster's rule), else the key
minus the cache's `ver:` / `lock:` prefixes. So a tenant's bucket, its sliding-log sequence and its lease are on one
node, and a cache entry, its version guard and its single-flight lease are on one node. Lua scripts keep working
unchanged; they are defined on each node on first use (`scriptOn`), and `defineCommand` falls back to `EVAL` on
`NOSCRIPT` as before.

## Decision 2: two rings, by eviction policy

| Ring | Nodes (spare) | Policy | Holds |
| --- | --- | --- | --- |
| `limiter` | `redis-rl-1..3` (`rl-4`) | `noeviction` | `rl:*` buckets and leases (ingest-api, rule-engine actions) |
| `cache` | `redis-cache-1..2` (`cache-3`) | `allkeys-lru` | `cfg:*`, `key:*`, their `ver:` guards and `lock:` leases |
| `ep-main` (not a ring) | `redis` + replica, Sentinel | `noeviction` | idempotency keys, usage counters, rule state |

A bucket must never be evicted silently (it would reset a tenant's budget), a cache key may be. Idempotency keys stay
on `ep-main`: they need failover (a lost key = a duplicate accepted) more than spread, and they are not part of S6-F5.

## Decision 3: what happens to moved state (strategy per process: `RING_STRATEGY`)

After a change a process keeps the previous ring for `RING_DUAL_READ_WINDOW_MS` (60 s); a draining node stays on the
read ring until removed (`VersionedRing.lookupForWrite` skips it).

| Strategy | Limiter buckets | Cache entries |
| --- | --- | --- |
| `immediate` | A moved tenant starts on its new owner with a full bucket: **at most one extra burst** per moved tenant (`ep_limiter_state_reset_total{reason=moved_no_state}`) | A miss on the new owner: origin load, bounded by single-flight and the origin cap |
| `dual-read` (default) | First touch in the window: **take** the tenant's keys on the old owner (`MULTI DUMP PTTL DEL`, atomic there) and **restore** them on the new one (`RESTORE` without `REPLACE`: if the new owner already has state, it wins). Once per tenant per process (memo + in-flight dedupe). | A miss on the new owner reads the old owner (entry, TTL, version floor) and adopts it if its version is at or above the floor; else `stale`, not served |
| `drain` | Dual-read for live traffic, plus the **mover** (`shard-migrator ring drain --move`) walking the draining node with `SCAN` and moving every key group the same way; the node is removed when empty | Same mover |

Invalidations delete on **every owner of the window** (current and previous), whatever the strategy, and raise the
version floor on both: no dual read and no rolled-back membership can bring a deleted entry back. A populate during
the window also respects the previous owner's floor (an invalidation from before the change lives there).

The plan asked for a Lua `migrate-in`; a script cannot touch two servers, so the move is two steps (take, restore)
with the take atomic on the old node. A failure between them loses that tenant's state: it gets a full bucket, the
`immediate` outcome, counted as `migrate_error`. Never two live copies.

**Over-admission bound (delivery guarantee input):** during a limiter reshard a moved tenant can be over-admitted by

- `immediate`: one burst (measured: exactly `burst` per moved tenant, `tests/sharding/test/redis-ring.int-spec.ts`);
- `dual-read` / `drain`: zero within one process (measured: 0 with 12 concurrent first touches per moved tenant);
  across processes, what the processes still on the old epoch admit before they apply it: at most
  `min(burst, their requests for that tenant during the skew)`, skew <= `RING_POLL_MS` (2 s). Their writes go to a
  fresh bucket on the old owner, which is dropped when they catch up (the new owner's state wins on restore).

## Decision 4: failure isolation per node

The limiter's breaker is per ring node (`ResilientLimiter` `partitionOf = ring.nodeFor`): a dead node sends only its
tenants to `LIMITER_FAILURE_POLICY`; the others keep exact Redis decisions (tested with a Toxiproxy cut). The cache
treats a dead node's keys as misses (origin load) exactly as Stage 5 treated a dead `redis-cache`. Clients are
connected when a node enters the membership, before traffic reaches it (`applyMembershipWhenReady`): the hot profile
has no offline queue, so a client still connecting would fail requests.

## Consequences

- Adding a node moves ~1/(N+1) of the tenants (the ring, [hashring.md](../hashring.md)), not ~N/(N+1).
- Memberships live in `pg-directory` `ring_membership` since step 5b (`RING_SOURCE=directory`, default): a change
  through `shard-migrator ring` (epoch + 1) commits with the map epoch, an audit row and `config.changed kind=ring`,
  which every follower applies at once (the poll stays as the safety net). The rings file (`.run/redis-rings.json`,
  seeded from `infra/compose/redis/rings.json`) is the bootstrap at start and the `RING_SOURCE=file` fallback.
- Two windows do not stack: changes are spaced by the window (runbook).
- A hot tenant still lands on one node: the ring spreads tenants, not one tenant's load (step 8, skew).
- `REDIS_RINGS=off` returns any service to the Stage 5 single nodes.
