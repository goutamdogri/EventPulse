# @eventpulse/cache (Stage 5, S5-F5)

Cache-aside with an in-process L1 and a Redis L2 (`redis-cache`, allkeys-lru, :6390). Step 2b puts tenant config
(`cfg:{tenant}`) and API keys (`key:{sha256}`) behind it; the notifier reuses it for endpoints.

```ts
const cache = new CacheAside<TenantSnapshot>(
  { name: 'cfg', l1: { maxEntries: 10_000, ttlMs: 300_000 }, ttlMs: 300_000, ...CACHE_DEFAULTS, ...cacheModePreset(mode),
    load: async (tenant) => { const s = await loadTenantSnapshot(pool, tenant); return s && { value: s, version: s.version }; } },
  { l2: redisL2(createRedis(cfg, { profile: 'hot', name: 'cache' })), metrics: new CacheMetrics(registry) },
);
await cache.get('acme');                 // value | null (does not exist)
await cache.invalidate('acme', version); // on config.changed
```

## Read path

| Step | What |
| --- | --- |
| L1 fresh | Return. XFetch may start a background refresh before expiry (`refreshAhead`). |
| L2 hit | Fill L1 with min(L1 TTL, the entry's remaining L2 TTL), return. |
| Miss | Single-flight (one load per key per process). Optional cross-node lease: `SET lock:<key> NX PX`, the others poll L2 every `pollMs` for up to `waitMs`, then load anyway. |
| Origin | A slot out of `originConcurrency` (wait ≤ `originQueueTimeoutMs`, else `CacheOverloadError`), `load()` with `originTimeoutMs` (else `CacheOriginError`). |
| Populate | L1 + L2 (Lua), unless an invalidation newer than the loaded version happened meanwhile. |
| Origin failed / overloaded | An expired L1 entry younger than `staleMaxAgeMs` is served and a retry scheduled; otherwise the error. Callers map both errors to 503. |

**Entries:** `{ v, ver, exp, neg, d }` in both levels: value, its version, absolute expiry, negative flag, last load
duration (the XFetch delta). `load()` returning `null` is cached as a negative entry for `negativeTtlMs`.

**TTL jitter:** `ttl × (1 − j + 2j × rand)`, drawn independently per level (default j = 0.2: 300 s → 240..360 s).

**Version guard (lost update):** `invalidate(key, v)` deletes the key and raises `ver:<key>` to `v` (kept 2 × ttl).
A populate of a version below it is refused, in L2 by one Lua script (every node) and in L1 by an in-process map.
So a reader that loaded the old value before the change cannot write it back afterwards. Without a version, only
loads in flight on the invalidating node are kept out. `redis-cache` may evict `ver:` keys (allkeys-lru); that only
reopens the race for that key, bounded by the entry TTL.

**L2 is never needed for correctness:** every L2 error is a miss or a skipped write (`ep_cache_l2_errors_total`).
Use the `hot` Redis profile (command timeout, no offline queue) so a dead L2 fails fast. With L2 down every node
loads from the origin, capped by `originConcurrency`.

**Penetration:** negative caching plus a bounded L1 (LRU, `maxEntries`).

## Keys

`<name>:<key>` (entry), `ver:<name>:<key>` (version guard), `lock:<name>:<key>` (lease).

## CACHE_MODE (experiment R6)

| Mode | Single-flight | Jitter | Refresh-ahead | Cross-node lease |
| --- | --- | --- | --- | --- |
| `naive` | no | 0 | no | no |
| `singleflight` | yes | 0.2 | no | no |
| `full` (default) | yes | 0.2 | XFetch, beta 1 | ttl 2 s, wait 500 ms |

## Metrics (label `cache`)

`ep_cache_requests_total{level,result}`, `ep_cache_origin_loads_total{outcome}`,
`ep_cache_origin_load_duration_seconds`, `ep_cache_coalesced_total`, `ep_cache_lease_waits_total{outcome}`,
`ep_cache_invalidations_total{source}`, `ep_cache_populate_rejected_stale_total{level}`,
`ep_cache_stale_served_total`, `ep_cache_refresh_ahead_total{outcome}`, `ep_cache_l2_errors_total{op,kind}`,
`ep_cache_origin_queue_depth`, `ep_cache_origin_inflight`, `ep_cache_l1_entries`, `ep_cache_ttl_seconds{level,kind}`.

## Tests

- Unit (`pnpm test`, fake clock + `MemoryL2`): read paths, jitter bounds and spread over 10 000 draws, negative TTL,
  L1 bound, single-flight (1000 concurrent misses → 1 load; `naive` → 1000), lease, version guard in L1 and L2,
  stale-while-error within and beyond the max age, timeouts, origin cap and overload, XFetch, metrics.
- Integration (`make cache-test-int`, real `redis-cache` + Toxiproxy): the Lua scripts, two nodes with / without the
  lease (1 vs 2 origin loads for 1000 concurrent misses), L2 cut off (reads served, origin cap held, recovery).
