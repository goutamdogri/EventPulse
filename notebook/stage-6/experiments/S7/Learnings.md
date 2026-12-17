# S7 Learnings: resharding a stateful Redis tier

In S5 and S6 I counted how many keys move when a node joins a hash ring. That is the data-movement cost. S7 is about
the other cost: **a key that moves loses its state unless someone carries it.** On a cache, that means a miss. On a
rate limiter, it means a bucket that starts full. Nothing errors and no request fails, but the system briefly gets
worse, for exactly the keys that moved.

How a request in EventPulse touches the two rings:

1. ingest-api authenticates the API key. It looks up `key:{sha256}` in L1, then in the L2 on the **cache ring**, then
   in Postgres (the origin).
2. It reads the tenant's limits from `cfg:{tenant}`, the same way.
3. It runs the token-bucket Lua script on `rl:tb:{tenant}` on the **limiter ring**. The bucket holds tokens and the
   last refill time. Every request takes one token; tokens come back at `rate_per_s`, up to `burst`.
4. Both rings place a key by its routing key (the tenant, or the sha of the API key) on a murmur3 ring with 256
   vnodes per node (`packages/redis-ring`). Every process follows the membership in pg-directory and polls it every
   2 s.

See also: `docs/runbooks/redis-add-node.md`, `packages/redis-ring/src/ring-redis.ts` (the strategies),
[S5](../S5/Learnings.md) and [S6](../S6/Learnings.md) (how many keys move). Hypothesis and predictions:
[Explanation.md](Explanation.md).

## Concepts

**What a moved bucket costs.** A tenant that sends faster than its limit keeps its bucket near 0. If the bucket moves
to a node that has never seen it, the Lua script finds no key and starts it full: `burst` tokens. The tenant gets
`burst` extra requests through, once. For one tenant that is small. For every moved tenant at the same moment, it is
`moved × burst` extra requests in about a second. If those requests protect a downstream (Kafka, Postgres), that is a
burst the limiter was supposed to prevent.

**What a moved cache entry costs.** The new owner misses, the service loads from the origin, and writes the result
to the new owner. Each moved key costs one origin load (fewer with singleflight, more with several processes). The
cost scales with the number of distinct keys that moved, not with traffic: a few hot keys cost little, and a million
keys at once is a stampede.

**The three strategies** (`RING_STRATEGY`):
- *immediate*: route with the new ring right away. All state on the old owner is lost: full buckets, cold entries.
  Old entries stay on the old node until they expire. If the node later leaves, keys move back onto stale data.
- *dual-read*: for `RING_DUAL_READ_WINDOW_MS` (60 s) keep the previous ring.
  - Cache: a miss on the new owner is retried on the old one (`ep_cache_l2_reshard_fallback_total`).
  - Limiter: the first write of a moved tenant first moves its bucket. `MULTI DUMP PTTL DEL` runs on the old owner,
    then `RESTORE` on the new one (`ep_limiter_state_migrated_total`).
  - The cost is one or two extra round trips per moved key, once.
- *drain*: before a node leaves, it is marked draining (it owns no new writes), and a mover copies every key it still
  holds to the new owner. Only then is it removed. Live traffic behaves like dual-read meanwhile. This is the only
  strategy that empties the node.

**Why removal is the dangerous half.** When a node joins, its old owners are still there to ask. When a node is
removed with `--force`, its keys are gone unless the strategy still reads from it during the window. A real node
failure is a removal with no window at all.

**Per-process memory of "already moved".** Each process remembers which tenants it has already moved. With two
ingest processes, the reset and migrated counters can count one tenant twice. The bucket itself is shared, so the
over-admission still happens once.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| accepted requests of over-limit tenants | flat at tenants × rate | a spike right after a ring change = buckets reset |
| `ep_limiter_state_reset_total` | 0 (dual-read / drain) | about moved tenants × processes = state not carried |
| `ep_limiter_state_migrated_total{result="error"}` | 0 | > 0 = migrate-in failing (LimiterStateMoveFailing alert) |
| L2 hit ratio | steady | a dip after a change = moved entries cold |
| origin loads | near 0 in steady state | a burst after a change = moved keys reloaded |
| `ep_cache_l2_reshard_fallback_total{result="hit"}` | > 0 only just after a change | 0 under dual-read = the fallback is not working |
| `ep_ring_epoch` of every process | equal within the poll interval | different for long = a process not following (RingMembershipSkew) |
| keys left on a removed node | 0 after a drain | > 0 = lost state (expected with `--force`) |

## Pitfalls

- **"Consistent hashing means only 1/N keys move, so resharding is cheap."** Moving few keys is cheap; losing their
  state is the cost, and it lands at the same moment for all of them.
- **Testing a reshard with idle tenants.** An idle tenant's bucket is already full, so a reset costs nothing. Only
  tenants at or above their limit show the over-admission.
- **A large L1 hiding the L2.** If every key stays in the in-process L1, the L2 ring is never read and the cache looks
  unaffected. S7 sets L1 to 16 entries on purpose.
- **Removing a node with `--force` and immediate.** Every key on it is lost. `shard-migrator` refuses without
  `--force` while the node still holds keys.
- **Two ring changes inside one window.** The second change replaces the previous ring that dual-read reads from. S7
  keeps 75 s between the add and the remove, longer than the 60 s window.
- **Reading per-process counters as per-tenant facts.** Resets and migrations are counted per process; over-admission
  is per bucket.
