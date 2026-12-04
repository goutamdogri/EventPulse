# @eventpulse/config-invalidator

Stage 5, S5-F5 (step 2b). How an API node reads tenant config and API keys through the cache, and keeps the cache
current. Design and numbers: [docs/cache-design.md](../../docs/cache-design.md); decision: [ADR 0017](../../docs/adr/0017-cache-invalidation.md).

## `TenantCaches`

One object per process that wires everything (ingest-api and query-api use it; the notifier will):

| Part | What | When |
| --- | --- | --- |
| `pool` | Postgres pool, origin of both caches (`CACHE_PG_POOL_MAX`, 4) | `DATABASE_URL` set |
| `redis` | `redis-cache` client, `hot` profile (fails fast) | `CACHE_L2=redis` (default) |
| `cfgCache` | `cfg:{tenant}` → `TenantConfig` (`@eventpulse/tenant-config`) | the service asks for it (`cfg` not `false`) |
| `keyCache` | `key:{sha256}` → tenant (`@eventpulse/tenant-auth`) | `AUTH_SOURCE=postgres` |
| `resolver` | `KeyResolver` for the guards: the key cache, `API_KEYS` as fallback | always |
| `invalidator` | `ConfigInvalidator` | `CFG_INVALIDATION=on` (default) and a cache exists |

`start()` starts the consumer in the background and retries every 5 s (the node serves meanwhile; the TTL bounds
staleness). `stats()` and `peek('cfg:acme' | 'key:<sha256>')` back `GET /debug/cache`.

## `ConfigInvalidator`

Consumes `config.changed` with its own group `cfg-inval-<service>-<host>-<pid>`, from latest, never committing
(every node needs every message: each has its own L1).

| kind | action |
| --- | --- |
| `tenant_config`, `limits` | `cfg.invalidate(tenant, version)` |
| `endpoint` | `cfg.invalidate(tenant, version)` + `endpoint.invalidate(id, version)` |
| `api_key` | `key.invalidate(key_hash, version)` |
| `rule` | ignored |
| undecodable | `cfg` from the Kafka key + `version` header; key / endpoint L1 cleared |

L1 is flushed when the consumer starts, on its first caught-up probe, and after it was not caught up for longer than
`CFG_INVAL_MAX_GAP_MS` (`GapTracker`, probe every `CFG_INVAL_PROBE_MS`).

## Env

`CFG_INVALIDATION` (on | off), `CONFIG_TOPIC` (config.changed), `CFG_INVAL_MAX_GAP_MS` (30000),
`CFG_INVAL_PROBE_MS` (1000); the caches' own: `CACHE_*`, `REDIS_CACHE_*` (`@eventpulse/cache`), `CFG_*`
(`@eventpulse/tenant-config`), `AUTH_*` (`@eventpulse/tenant-auth`).

## Metrics

`ep_cache_invalidation_lag_seconds{kind}` (now − `changed_at`), `ep_cache_invalidation_events_total{kind,outcome}`,
`ep_cache_invalidation_flushes_total{reason}`, `ep_cache_invalidation_caught_up`,
`ep_cache_invalidation_last_caught_up_age_seconds`.

## Tests

`pnpm test`: unit (each kind, the decode fallback, metrics, group id, `GapTracker`, env).
End to end with admin-api, the relay and ingest-api: `tests/correctness/test/cache-invalidation.e2e-spec.ts`
(limits within 2 s, revoke → 401 within 2 s, lost invalidation bounded by the TTL, hit ratio, penetration).
