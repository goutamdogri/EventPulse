# ADR 0017: Config cache invalidation by event-driven delete, with the TTL as the safety net

- **Status:** Accepted for Stage 5. To revisit with the numbers of experiments R6 (stampede modes) and R7 (staleness).
- **Date:** 2026-12-03
- **Author:** Goutam Dogri
- **Stage:** 5, requirement S5-F5 (step 2b)
- **Affects:** `packages/cache`, `packages/tenant-config`, `packages/tenant-auth`, `packages/config-invalidator`,
  `services/ingest-api`, `services/query-api`, [cache design](../cache-design.md)

## Context

Tenant config (limits from step 4 on) and API keys are read on every request. Postgres must not be on that path,
so they are cached per node (L1) and in a shared `redis-cache` (L2). The admin API already writes every change in a
transaction with an outbox row, and the relay publishes it to `config.changed` (ADR 0007), with the tenant's
`config_version`. The question is how a cached entry learns that it is out of date, and what the bound is when that
fails.

## Options

1. **Event-driven delete + TTL safety net.** Each node consumes `config.changed` with its own group and deletes the
   key from L1 and L2 (with a version guard); the next read loads from Postgres. TTL 5 min ± 20 %.
2. **Write-through from the event.** The event carries the new state (v2 does, for most kinds); each node writes it
   into the cache instead of deleting.
3. **Short TTL only** (no consumer): e.g. 5 s.

| | 1. Delete + TTL | 2. Write-through | 3. Short TTL |
| --- | --- | --- | --- |
| Freshness, normal | invalidation lag (measured max 88 ms over 8 changes) | same | up to TTL × 1.2 (6 s) |
| Freshness, lost event | TTL × 1.2 = 6 min | 6 min, or never if no TTL | 6 s |
| Origin load | one query per key per node per change, plus one per TTL | none per change | one per key per node per 5 s, always |
| Correctness risks | delete is idempotent; a slow reader re-caching old data → solved by the version guard | the cached value is whatever the event says: needs the effective view computed exactly like the loader (defaults, endpoint ids), ordering per key, and a version guard anyway; a schema change touches every consumer | none, but staleness is permanent |
| Moving parts | consumer per node | consumer per node + a second way to build the snapshot | none |

## Decision

Option 1. The loader stays the single definition of a `TenantConfig`; the event only says "version N exists". The
version passed to `invalidate()` is the event's `config_version`, so no load older than the change can be cached
afterwards, on any node, at any level. API keys use the same scheme with the tenant's version (a revoked key is a
negative entry carrying it).

Details that make it hold:

- One consumer group per process (`cfg-inval-<service>-<host>-<pid>`), from *latest*, never committing.
- L1 flushed at consumer start, on the first caught-up probe, and after a gap longer than `CFG_INVAL_MAX_GAP_MS`.
- An undecodable event still invalidates `cfg` from the Kafka key and the `version` header.
- The TTL is the bound when everything else fails: **6 min** for config, **36 s** for API keys.

## Consequences

- A limit change normally takes effect in well under the 2 s target (G20). If an event is lost (relay down and
  rows purged, a consumer bug), a node can serve the old limits for up to 6 min; `CFG_TTL_MS` is the knob, at the
  cost of one origin query per tenant per node per TTL.
- Every change costs N origin queries (one per node), coalesced by single-flight and, in `CACHE_MODE=full`, by the
  cross-node lease. At the admin write rates of this system that is negligible.
- Kafka down does not stop the API: nodes serve from cache and the TTL bounds staleness.
- Revisit if R7 shows invalidation lag above the target under load, or if config changes become frequent enough that
  per-change origin queries matter (then option 2 for the hot kinds).
