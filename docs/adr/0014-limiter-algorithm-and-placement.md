# ADR 0014: Token bucket for per-tenant ingest limits, as an atomic Redis Lua script using Redis TIME

- **Status:** Accepted: the algorithm (step 3a), its measured cost (step 3b, experiment R1 to extend) and its placement
  at ingest (step 4).
- **Date:** 2026-12-03
- **Author:** Goutam Dogri
- **Stage:** 5, requirements S5-F1 and S5-F2
- **Affects:** `packages/ratelimit`, `services/ingest-api` (step 4: `src/limits/`), [limiter design](../design/limiter.md)

## Context

Every tenant has a sustained rate (`rate_per_s`) and a `burst` (step 1, `tenant_limits`). The ingest API is several
nodes, so the counter must be shared, and the check-and-update must be atomic across nodes. The PRD asks for three
interchangeable algorithms behind one interface. We also built a fourth, the sliding log, as an exact reference.

## Options

| | Token bucket | Fixed window | Sliding window counter | Sliding log |
| --- | --- | --- | --- | --- |
| Matches the limit model (sustained rate + burst) | yes, both parameters directly | rate only; the burst is whatever the window allows | rate only | rate only |
| Worst case in a short interval | `burst + rate × T` | **2 × limit** across a boundary (reproduced by the boundary test) | ≈ limit (assumes even spread) | exactly limit |
| State per tenant | 1 hash, 2 fields | 1–2 counters | 2 counters | one member per admitted unit (memory grows with the limit) |
| Redis work per request | 1 script: HMGET + HSET + PEXPIRE | GET (+ INCRBY) | MGET (+ INCRBY + PEXPIRE) | ZREMRANGEBYSCORE + ZCARD + ZADD × cost |
| Retry-After | exact closed form | window end | exact closed form | exact (oldest entry) |

### Measured (step 3b, `make limiter-bench`, rate 50/s, burst 50)

| | token | fixed | sliding | sliding-log |
| --- | --- | --- | --- | --- |
| Redis commands per request (inside scripts too) | 5.0 | 3.3 | 3.5 | 6.8 |
| Memory per tenant | 112 B | 94–184 B | 96–187 B | 1 712 B |
| Redis CPU per 1000 requests | 19.5 ms | 13.8 ms | 15.8 ms | 19.7 ms |
| Most admitted in 1 s at a window edge (boundary pattern, limit 50) | 99 (burst + rate, by design) | **100** | 50 | 64 (client time skew) |

The other algorithms are 20–30 % cheaper in Redis CPU, but none of them models the burst. The cost of the token
bucket stays small: about 50 000 checks per Redis core-second. Reports: `docs/generated/limiter-bench/`;
[ADR 0015](0015-redis-vs-in-process-limiter.md) covers direct vs lease.

## Decision

1. **Token bucket for ingest** (`LIMITER_ALGORITHM=token`, the default). It is the only option whose two parameters
   are the two limits tenants have: it allows a controlled burst, then the sustained rate. Its worst case is
   bounded and proven by a property test: at most `rate × T + burst` in any interval. It keeps constant state per
   tenant.
2. **One atomic Lua script per request, with time from `redis.call('TIME')`.** Clocks on the nodes never matter, and
   time going back after a failover neither refills the bucket nor drives it negative.
3. **Integer math** (micro-tokens, ms) in the scripts and in identical in-memory twins. Decisions are bit-identical
   (the oracle test), so the twins can serve as the local fallback and as the lease limiter's local balance without
   behaving differently.
4. **All four algorithms stay** behind the same interface for experiment R1 and the benchmark (step 3b). The sliding
   log is the accuracy reference; it is not for production.

### Placement at ingest (step 4)

5. **One express middleware before the body parser**, for `POST /v1/events`: authenticate (cached key lookup) -> load
   the tenant's limits (cached config) -> payload cap (413 by `Content-Length`, or the body parser's per-request
   `limit` for a chunked body) -> `consume(tenant, {rate_per_s, burst})` with cost 1 -> (step 7: the per-node
   bulkhead). A denied or oversized request is never read or parsed. Rejected alternatives:
   - *A Nest guard or interceptor:* Nest runs after the global body parser, so every denied request would still
     be read and parsed (and a 1 MB flood would cost its bytes).
   - *Before authentication (by IP or by key string):* the limit is per tenant, and a key string is not yet a tenant.
     Authentication is cheap here (L1 hit) and unknown keys are 401 without touching the bucket.
6. **Authenticate once:** the middleware sets `req.tenantId`; `ApiKeyGuard` keeps it and does not resolve again.
7. **Key `rl:tb:{tenant}`** in `ep-main`, shared by every node: the limit is per tenant across the fleet (multi-node
   test: 3 nodes, 99.96/s admitted against 100/s). The `{tenant}` hash tag keeps a tenant's limiter keys on one slot.
8. **Cost model: 1 token per request that passes authentication and the payload cap**, whatever happens after it.
   Validation failures (400), idempotency conflicts (409/422) and idempotent replays spend a token: knowing any of
   these needs the body, and the point is to refuse before reading it. 401 and 413 cost nothing. Weighted cost (by
   bytes or by batch size) is possible through `cost` but not used: one request = one event today.
9. **Limits from Postgres via the config cache;** changes reach the nodes through `config.changed` (0.05-0.44 s
   measured). With `AUTH_SOURCE=env` there is no tenant store and `DEFAULT_TENANT_LIMITS` apply.
10. **`RATE_LIMIT_ENABLED=false` skips only the bucket;** the payload cap stays. Limiter errors fail open until the
    failure policy (step 6, ADR 0016) decides per mode.

## Consequences

- One Redis round trip per ingest request (≈ 0.1–0.3 ms on the local network) and one hot key per tenant. Step 3b
  measures the ceiling and offers the lease (two-level) limiter for tenants above it.
- Limiter keys live in the main Redis (`ep-main`, `noeviction`): an evicted bucket would hand out a full burst.
- A Sentinel failover can lose the most recent writes (asynchronous replication), so a bucket may come back fuller
  than it was: at most one burst extra per failover. This is accepted; experiment R3 measures it.
- Redis being down is handled by the failure policy (step 6, ADR 0016), not by the limiter itself.
- Every ingest request now does one Lua call before its body is read. A denied request costs about one cached
  lookup and one round trip; the parser and Kafka never see it.
- A client that sends bad bodies or retries idempotent requests spends its own budget. That is intended: the limiter
  protects the API, and these requests cost the API work.
