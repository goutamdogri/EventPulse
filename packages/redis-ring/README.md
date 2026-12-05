# @eventpulse/redis-ring

Stage 6 (S6-F5, step 5a): client-side Redis sharding with the hash ring of `packages/hashring`.
Design and bounds: [ADR 0023](../../docs/adr/0023-redis-client-side-sharding.md); operations:
[runbook](../../docs/runbooks/redis-add-node.md).

- `RingRedis`: a `RedisRouter` (packages/redis). `clientFor(routingKey)` = the node on the write ring; `previousFor`
  (dual-read / drain), `ownersFor` (invalidations), `prepareWrite` (moves a tenant's limiter keys on first touch),
  `applyMembership` / `applyMembershipWhenReady` (atomic swap, reshard window), per-node clients connected up front.
- `openRing()` + `RingFollower`: reads `.run/redis-rings.json` (seed `infra/compose/redis/rings.json`), polls it.
- `moveKeys` (take on the old node in one `MULTI DUMP PTTL DEL`, `RESTORE` without `REPLACE` on the new one),
  `drainNode` (the drain mover), `ringsConfigFromEnv` (`REDIS_RINGS`, `RING_STRATEGY`, ...), `RingMetrics`.

Tests: `src/*.spec.ts` (routing, windows, atomic swap, env) and `tests/sharding/test/redis-ring.int-spec.ts`
(`make redis-ring-int`: real ring nodes, Toxiproxy).
