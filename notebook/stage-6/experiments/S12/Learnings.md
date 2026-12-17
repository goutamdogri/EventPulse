# S12 Learnings: control plane vs data plane

EventPulse's shard directory (`pg-directory`) is the **control plane**. It knows which shard every tenant lives on,
and it is where tenants are placed and moved. The **data plane** is every service writing and reading tenant data
on the shards.
- The services never ask the directory per request. Each runs a `ShardRouter` that loads the whole map once and
  keeps it in memory.
- The router learns about changes in two ways:
  1. a `config.changed` event (directory outbox → outbox-relay → Kafka), the fast path;
  2. a poll of the map epoch every `SHARD_MAP_POLL_MS` (5 s), the safety net for lost events.

So the two planes fail differently. This experiment checks how.

See also: `docs/shard-directory.md`, `docs/sharding-strategy.md`, ADRs `docs/adr/0024-shard-directory-and-placement.md` and `docs/adr/0025-tenant-migration-and-fencing.md`, steps 5b and 6b
of `docs/plans/stage-6-server-build-plan.md`, `db/shard-migrations/0006_tenant_fence.sql`. Hypothesis and
predictions: [Explanation.md](Explanation.md).

## Concepts

**A cached map keeps the data plane alive.** While the directory is down, a router still knows where every tenant
it has seen lives, so writes for those tenants go on. What stops:
- learning about changes;
- placing a new tenant (tenant creation fails with `503 directory_unavailable`);
- resolving a tenant the router has never seen (a cache miss).

`ep_shard_map_age_seconds` shows how long the map has gone unconfirmed.

**Refuse vs hang.** A directory that refuses connections fails fast (ECONNREFUSED). One that hangs, as in a
network partition, makes every caller wait for its timeout: the connection timeout is 1 s and the query timeout
2 s in the router's directory pool. A hang is the worse outage: callers are slow, not just failing. Timeouts are
what turn a hang into a fast failure.

**Propagation window.** After a change, each router stays stale until its event arrives or its next poll. With
the event path that is tens to hundreds of milliseconds. Without it, up to `SHARD_MAP_POLL_MS`. For a while some
routers route with the old map, and nothing can make that window zero.

**Fencing makes the window safe.** When a tenant moves, its old shard gets a `tenant_fence` row, and a trigger on
every tenant table rejects that tenant's writes:
- `freezing` → `EP002`: during the cutover; the router waits and retries.
- `moved` → `EP001`: after the flip; the router drops the cached placement, reloads the map and retries once on
  the new shard.

So a stale router does not write to the wrong place. It finds out on its first write. Without the fence it keeps
writing to the old shard until it learns, and those writes are stranded where nobody reads them.

**Stale + down together.** If the directory goes down right after a move, the fence still tells a stale router
"not here", but the router cannot learn where to go. The moved tenant's writes fail until the directory is back:
unavailable, but not wrong. Other tenants are not affected. This is the right trade (safety over availability, for
one tenant).

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| `ep_shard_map_age_seconds` | < poll interval (5 s) | growing = the directory is unreachable from this service |
| `ep_shard_map_epoch` across instances | all the same within a second | one behind for > 5 s = events lost and poll failing |
| `ep_shard_map_refresh_total{result="error"}` | 0 | climbing = directory down (routing goes on from cache) |
| `ep_fenced_writes_total{reason="moved"}` | a few right after a move | sustained = a router that does not learn (stuck map) |
| `ep_shard_route_errors_total{reason="directory_unavailable"}` | 0 | > 0 = cache misses or moved tenants during an outage |
| tenant creation 503 | 0 | the control plane is down |

## Pitfalls

- **Treating "routers are up" as "the directory is fine".** The data plane hides a dead control plane until
  something changes or a new tenant arrives. Alert on map age, not on errors.
- **Relying on events alone.** Kafka events can be lost or late. The poll is what bounds the stale window, so the
  window is the poll interval, not the event latency.
- **Moving data without fencing.** Any router that has not learned yet writes to the old shard, and those writes
  are lost to readers. The fence turns a silent data bug into a visible retry.
- **No timeouts on the control-plane client.** A hanging directory would block every placement, and every cache
  miss, for as long as the TCP stack waits.
- **Cold start during an outage.** A router that starts while the directory is down has no map at all: it cannot
  route anything. The cache only helps instances that were already running.
