# Cache design: tenant config and API keys (S5-F5)

Every ingest request needs two lookups that used to hit Postgres: the API key → tenant, and (from step 4 on) the
tenant's limits. Both are read through a two-level cache-aside layer (`packages/cache`) and invalidated by the
`config.changed` events the admin API already publishes through the outbox. Decision and alternatives:
[ADR 0017](adr/0017-cache-invalidation.md). Failure behaviour: [failure policy](failure-policy.md).

## What is cached

| Cache | Key | Value | Origin (one indexed query) | TTL | Negative TTL | Version |
| --- | --- | --- | --- | --- | --- | --- |
| `cfg` (`packages/tenant-config`) | `cfg:{tenant}` | `TenantConfig`: `tenantId`, `version` (= `tenants.config_version`), `config`, `configVersion`, `limits` (effective, defaults applied), `endpointIds` | `SNAPSHOT_SQL`: `tenants` ⟕ `tenant_config` ⟕ `tenant_limits` + endpoint ids | `CFG_TTL_MS` 5 min ± `CFG_TTL_JITTER` 20 % | `CFG_NEG_TTL_MS` 30 s (unknown tenant) | `config_version` |
| `key` (`packages/tenant-auth`) | `key:{sha256(api key)}` | tenant id | `api_keys` ⋈ `tenants` by `key_hash` | `AUTH_CACHE_TTL_MS` 30 s ± `AUTH_CACHE_JITTER` 20 % | `AUTH_NEG_TTL_MS` 5 s (unknown or revoked key) | the tenant's `config_version` |
| `ep` (notifier, step 9b) | `ep:{endpoint_id}` | endpoint | | | | |

- The raw API key never reaches the cache, Redis or a log: only its sha256.
- A **revoked** key is a negative entry *with a version* (`{value: null, version}`), so the version guard below
  accepts it after the revoke's invalidation, and a node that has not seen the event still refuses the key once its
  entry expires.
- The API-key cache has no stale-while-error (`staleMaxAgeMs: 0`) and no refresh-ahead: authentication must not
  outlive a revoke by more than the TTL, even while Postgres is down (then it answers 503).
- One `cfg` key holds descriptive config and limits together. Limits could have had a shorter TTL; they do not,
  because invalidation is the primary path and the TTL is only the safety net (bound below).

## Levels and read path

```
get(key)
  L1  in-process LRU (CACHE_L1_MAX_ENTRIES 10 000)       fresh hit -> return
  L2  redis-cache :6390, allkeys-lru, 256 MB             hit -> fill L1 with min(own TTL, L2 remaining) -> return
  origin  Postgres pool (CACHE_PG_POOL_MAX 4)            single-flight per key, origin cap 16 per cache per node,
                                                          2 s load timeout, 1 s slot wait; versioned populate
```

- **Envelope** (L1 and L2): `{ v, ver, exp, neg }`. `exp` is absolute, so L1 copies an L2 entry with its remaining
  TTL in one round trip (assumes NTP-synchronised nodes).
- **Jitter:** `ttl × U[1 − j, 1 + j)`, drawn independently for L1 and L2, so entries written together do not expire
  together.
- **Single-flight:** concurrent misses of one key in one process share one load (1000 concurrent misses → 1 origin
  query, `packages/cache` tests). `CACHE_MODE=full` adds a cross-node lease (`lock:` key, the winner loads, the others
  poll L2 for up to 500 ms) and XFetch refresh-ahead. `CACHE_MODE` is the knob of experiment R6.
- **Penetration:** negative caching; L1 is bounded by `maxEntries`. One unknown key asked 200 times costs one
  origin query; 200 *different* random keys cost 200 indexed lookups (measured below). Bounding that flood is the
  rate limiter's job (step 4), not the cache's.

## Invalidation

```
admin-api   BEGIN; write row; tenants.config_version += 1; INSERT outbox (config.changed v2); COMMIT
   │
outbox-relay ──► config.changed (key = tenant, headers kind + version)
   │
   ├──► ingest-api node 1   ConfigInvalidator (group cfg-inval-ingest-api-<host>-<pid>)
   ├──► ingest-api node 2   ConfigInvalidator (its own group)
   └──► query-api  node 1   ConfigInvalidator (its own group)
             │
             ├─ tenant_config | limits  → cfg.invalidate(tenant, version)
             ├─ endpoint                → cfg.invalidate(tenant, version)  (+ ep.invalidate(id) in the notifier)
             ├─ api_key                 → key.invalidate(key_hash, version)
             └─ rule                    → ignored (the rule engine has its own consumer)

invalidate(k, v):  L1 delete + in-process min version
                   L2 DEL <name>:<k>; SET ver:<name>:<k> v PX 2×ttl   (every node does it; N deletes are harmless)
```

- **Every node needs every message** (each has its own L1): one consumer group per process, starting at *latest*,
  never committing. A new process starts with an empty L1 anyway, so it needs no history.
- **Version-guarded populate (lost-update race):** a reader that loaded version 7 just before the change to 8 cannot
  write 7 back after the invalidation, neither in L1 nor in L2 (Lua: populate only if `loaded ≥ GET ver:`). The
  version passed is the event's `tenants.config_version`, for API keys too.
- **Min-version loads (Stage 6, S6-F2):** cache misses read the core **replica** when it is fresh enough
  (`packages/pg` ReadRouter, routes `cfg.snapshot`, `auth.api_key`, `notifier.endpoint`). The guard above keeps an
  old version out of the cache, but it would still be *returned* to the caller, and every miss would read the same
  stale version until the replica caught up. So the cache passes its highest invalidated version to the loader
  (`LoadContext.minVersion`) and the loader asks the router for at least that version: a replica row below it is
  replaced by a primary read (`ep_pg_read_route_total{reason="min_version"}`). Unknown tenants and keys are confirmed
  on the primary (`primaryOnEmpty`), so a key created a moment ago authenticates at once. Proved under real lag in
  `tests/correctness/test/read-routing.e2e-spec.ts` (replay paused on the replica); with `minVersion` forced to 0 the
  same test fails (the old limits keep being served). Details: [postgres-notes.md](postgres-notes.md#read-routing-s6-f2-step-2b).
- **Readiness flushes:** L1 is cleared when the consumer starts (anything cached before it listened) and again on its
  first "caught up" probe (closes the window while the group is being assigned partitions).
- **Gaps:** a probe every `CFG_INVAL_PROBE_MS` (1 s) compares the consumer's positions with the topic's high
  watermarks. Not caught up for longer than `CFG_INVAL_MAX_GAP_MS` (30 s) → L1 is flushed (`ep_cache_invalidation_flushes_total{reason="gap"}`).
  L2 is not flushed: other nodes keep deleting it.
- **Undecodable message** (Schema Registry down): the Kafka key is the tenant and the headers carry kind and
  version, so `cfg` is still invalidated exactly; the key and endpoint caches drop their whole L1 (entity unknown).
- **Consumer not running** (Kafka down at start): the node serves anyway, retries every 5 s, and the TTL is the bound.
- `CFG_INVALIDATION=off` disables the consumer (the lost-invalidation test, experiment R7).

## Staleness bounds

| Situation | Bound | Measured (`tests/correctness/test/cache-invalidation.e2e-spec.ts`, 2026-12-03, `docs/generated/outbox-measurements.json`) |
| --- | --- | --- |
| Normal: admin 200 → node serves the new limits | `CFG_INVALIDATION_TARGET_MS` = **2 s** (relay poll + Kafka + one delete) | 8 changes: p50 **24 ms**, max **88 ms** (152 ms in an earlier run) |
| Normal: API key revoke → 401 | 2 s | 3 revokes: max **25 ms** |
| `config.changed` message lost, or the consumer down | `ceil(CFG_TTL_MS × (1 + CFG_TTL_JITTER))` = 300 s × 1.2 = **6 min** for config; 30 s × 1.2 = **36 s** for API keys | with `CFG_TTL_MS` 3 s: old value served until 3.50 s, new from 3.52 s, bound 3.6 s |
| Consumer lagging more than 30 s | L1 flushed; then L2 (deleted by other nodes) or origin | unit tested (`GapTracker`) |
| Postgres down | config: stale up to `CFG_STALE_MAX_AGE_MS` (15 min) past expiry, then 503; API keys: none (503) | `packages/cache` unit tests |

`GET /debug/cache` reports `lostInvalidationBoundMs` (360 000 with the defaults). The lag of every applied event is
`ep_cache_invalidation_lag_seconds{kind}` (`now − changed_at`, so it includes the relay).

## Hit ratio

A warm tenant: 500 reads → L1 hit ratio **1.0**, 0 origin queries (same test). In steady state the origin sees about
one query per key per node per TTL (5 min for config, 30 s for keys), plus one per invalidation per node.

## Consistency cost of two levels

- L1 is per node: after an invalidation each node misses once, so N nodes → up to N origin queries (one with the
  lease, since L2 is refilled by the first).
- L1 never outlives its L2 entry (its TTL is capped by the L2 remaining TTL), so an L2 delete plus the invalidation
  event reach every level; without events, L1 ≤ L2 ≤ TTL × 1.2.
- L2 is a plain cache: `allkeys-lru`, no persistence, no replica. Losing it costs hit ratio only. It is separate
  from the main Redis (`noeviction`), whose limiter and idempotency keys must never be evicted.

## Operations

- `GET /debug/cache` (ingest-api, query-api): stats of both caches, L2 status, the invalidator (ready, caught up,
  positions, counts) and the lost-invalidation bound.
- `GET /debug/cache?key=cfg:acme` / `?key=key:<sha256>`: what L1 and L2 hold for one key.
- `GET /debug/tenant-config/:tenant` (ingest-api): the config as this node serves it.
- Metrics: `ep_cache_*` (`packages/cache/README.md`), `ep_cache_invalidation_lag_seconds{kind}`,
  `ep_cache_invalidation_events_total{kind,outcome}`, `ep_cache_invalidation_flushes_total{reason}`,
  `ep_cache_invalidation_caught_up`, `ep_cache_invalidation_last_caught_up_age_seconds`.
