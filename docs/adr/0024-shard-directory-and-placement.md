# ADR 0024: A shard directory with explicit placements, the ring for new tenants, pins as desired placement

- **Status:** Accepted for Stage 6.
- **Date:** 2026-12-05
- **Author:** Goutam Dogri
- **Stage:** 6, requirement S6-F5 (steps 5b, 5c)
- **Affects:** `db/directory-migrations` 0002-0003, `packages/shard-router`, every service holding tenant rows,
  `tools/shard-migrator`, [sharding strategy](../sharding-strategy.md), [shard directory](../shard-directory.md)

## Context

Tenant data moves from one Postgres to several shards. Every request must find its tenant's shard; tenants must be
movable later (step 6) without rewriting where everyone looks; operators must be able to pin a big tenant.

## Options

1. **Pure function of the tenant id** (hash mod N, or the ring alone). No lookup table. But adding a shard moves data
   implicitly (whatever the function says now IS where the data must be), and a tenant cannot be moved alone or pinned.
2. **Directory of explicit placements (chosen)**, the ring only to choose a NEW tenant's shard. One extra lookup, made
   free by a cached map in every process; a move is a row update with an epoch; pins are rows too.
3. Directory inside each shard (no central service). Every lookup becomes a fan-out or a guess.

## Decision

- `tenant_placement` is the **actual** placement: where the data is. Only tenant creation and (step 6) the migrator
  change it. Routing reads it and nothing else.
- `tenant_override` is a **desired** placement: an operator pin. It decides where a NEW tenant goes and is the target
  the migrator works toward; it never redirects traffic. Pinning a placed tenant elsewhere answers 202 with a planned
  move. (The plan's sketch said "override > placement" for routing; that would send traffic to a shard without the
  data while a move is only planned.)
- The ring (`packages/hashring`, active shards by weight) places a new tenant that has no pin. It decides nothing for
  tenants already placed: rebalancing them is an explicit operation (step 9), never a side effect of adding a shard.
- **Epoch:** every directory change bumps `shard_map_epoch` in the same transaction as the change, an audit row and a
  `config.changed kind=shard_map` outbox row. Routers apply an event only if its epoch is newer; a poll catches lost
  events. Same scheme for the Redis ring memberships (kind `ring`).
- **Directory down = control plane down, data plane up:** routers keep the cached map; only creations, cache misses
  and changes fail (503 `directory_unavailable`). The directory is not on any request path.
- **API key index** in the directory: authentication needs key -> tenant before it knows the shard; the key row
  stays on the shard (revocation is checked there).
- **DSNs without credentials** in the directory; each service adds its own.

## Consequences

- One more database to run and back up; its loss stops creations and moves, not traffic.
- Existing tenants were placed on s1 (their data is there) by `shard-migrator bootstrap`; the spread improves as new
  tenants arrive and with step 9's rebalance.
- Every tenant-scoped query goes through `TenantDb` (lint-enforced); a forgotten query on the core pool is a test
  failure, not a production surprise.
- Moves (step 6) need only: copy, fence (SQLSTATE `EP001`, already retried once by `withTenantTx`), update the
  placement with a new epoch.
