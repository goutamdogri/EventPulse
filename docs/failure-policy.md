# Failure policy (Stage 5)

What each Stage 5 component does when one of its dependencies is slow or down, and why. Rows are added by the step
that builds the behaviour; step 6 completes the document (limiter rows, ADR 0016), step 9c adds the webhook rows.
"Measured effect" holds the test numbers for now and is refined by experiments.

| Dependency | Failure | Policy | Rationale | Measured effect |
| --- | --- | --- | --- | --- |
| Redis cache (L2, `redis-cache`) | down or slow (`commandTimeout`, no offline queue, no retries) | Every L2 error is a miss; reads fall through to Postgres with per-key single-flight and an origin cap of 16 concurrent loads per cache per node (`CACHE_ORIGIN_CONCURRENCY`), a slot wait of 1 s (`CACHE_ORIGIN_QUEUE_TIMEOUT_MS`), then 503 `tenant_store_unavailable`. L1 keeps serving what it has. L2 writes are best-effort. | L2 is a cache, never needed for correctness; the cap keeps a cold fleet from turning an L2 outage into a Postgres outage. | `packages/cache` integration tests (L2 cut by Toxiproxy): reads served, origin concurrency never above the cap, back to L2 hits after recovery. |
| Postgres (config origin) | slow (> `CACHE_ORIGIN_TIMEOUT_MS` 2 s) or down | Tenant config: serve the expired L1 entry up to `CFG_STALE_MAX_AGE_MS` (15 min) past expiry, retry in the background; beyond that, or with nothing cached, 503 `tenant_store_unavailable`. API keys: no stale serving; a key whose entry expired gets 503 (never a 401 for a valid key, never a 200 for a revoked one). | Limits that are a few minutes old are better than refusing all traffic; authentication must not outlive a revoke by more than its TTL. | `packages/cache` unit tests (stale within / beyond max age, timeouts, overload). |
| Kafka `config.changed` | consumer down, lagging, or an event lost | Serve from cache; the TTL bounds staleness: 6 min for config (`CFG_TTL_MS` × 1.2), 36 s for API keys. Lagging > 30 s (`CFG_INVAL_MAX_GAP_MS`): L1 flushed. Consumer start retried every 5 s. | The event is the fast path, the TTL the guarantee. | `cache-invalidation.e2e-spec.ts`: TTL 3 s → new value at 3.52 s (bound 3.6 s). |
