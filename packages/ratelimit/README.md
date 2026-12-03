# @eventpulse/ratelimit

Stage 5, S5-F2 (step 3a). A single `RateLimiter` interface with four algorithms. Each is an atomic Redis Lua script
that takes its time from Redis `TIME`, and each has an in-memory twin that uses the same integer math. Design:
[docs/design/limiter.md](../../docs/design/limiter.md); decision: [ADR 0014](../../docs/adr/0014-limiter-algorithm-and-placement.md).

```ts
import { createLimiter, limiterConfigFromEnv } from '@eventpulse/ratelimit';

const lim = createLimiter(limiterConfigFromEnv().algorithm, { backend: 'redis', redis }); // hot-profile ep-main client
const d = await lim.consume(tenantId, { ratePerS: 100, burst: 200 });
if (!d.allowed) reply(d.retryAfterMs < 0 ? 413 : 429, { retryAfterMs: d.retryAfterMs });
```

| `LIMITER_ALGORITHM` | Script | Keys |
| --- | --- | --- |
| `token` (default) | `lua/token_bucket.lua` | `rl:tb:{tenant}` |
| `fixed` | `lua/fixed_window.lua` | `rl:fw:{tenant}:<window>` |
| `sliding` | `lua/sliding_window.lua` | `rl:sw:{tenant}:<window>`, previous window |
| `sliding-log` | `lua/sliding_log.lua` | `rl:sl:{tenant}`, `rl:sl:{tenant}:seq` |

- `Decision`: `allowed`, `remaining`, `retryAfterMs` (exact; `-1` = never, because cost is above the burst / limit),
  `limit`, `resetMs`, `source`.
- Limits on the spec (to keep the math exact): `ratePerS` from 0.001 to 10^6 (rounded to 3 decimals), `burst` an
  integer from 1 to 10^8, `windowMs` up to 1 day, `cost` an integer from 1 to 10^6.
- `MemoryLimiter` is the twin: injectable clock, bounded by `maxKeys`, and a synchronous `consumeSync`.
- The test variant (`new RedisLimiter(alg, redis, { testClock })`, `consumeAt`) takes the time as an argument. It is
  for tests only.

Used at ingest (step 4) by `services/ingest-api/src/limits/`: before the body is parsed, cost 1 per request
(`RATE_LIMIT_ENABLED`, `LIMITER_ALGORITHM`, `LIMITER_MODE`; ADR 0014 placement).

## Lease limiter (step 3b)

```ts
const lim = new LeaseLimiter({ source: new RedisLeaseSource(redis), size: 10, ttlMs: 1_000 }); // LIMITER_MODE=lease
```

Spends blocks leased from the same `rl:tb:{tenant}` bucket (`lua/lease.lua`) locally, with one lease call in flight
per tenant. After a short lease it waits until a whole lease has refilled. Unused tokens expire after
`LEASE_TTL_MS` and are not returned. `leaseConfigFromEnv`: `LIMITER_MODE` (direct | lease), `LEASE_SIZE` (10) or
`LEASE_TARGET_MS` + `LEASE_NODES`, `LEASE_TTL_MS` (1000). Over-admission bound:
`nodes × (LEASE_SIZE + maxCost − 1)` beyond `rate × T + burst`
([ADR 0015](../../docs/adr/0015-redis-vs-in-process-limiter.md)). `MemoryLeaseSource` (the twin) is for tests.

## Failure policy (step 6, S5-F4)

```ts
const lim = new ResilientLimiter(inner, { ...resilientConfigFromEnv(process.env, 'local'), name: 'ingest', metrics });
```

Breaker (`packages/retry`) + `LIMITER_FAILURE_POLICY` `open` | `closed` (throws `LimiterUnavailableError`) | `local`
(an in-memory bucket at 1 / `LIMITER_EXPECTED_NODES` of the limit). The timeout is the Redis client's
`commandTimeout` (`LIMITER_TIMEOUT_MS`, 5 ms). [ADR 0016](../../docs/adr/0016-limiter-failure-policy.md).

## Usage counters (step 5, S5-F3)

`UsageRecorder` (ingest-api) adds `record(tenant, 'allowed' | 'denied' | 'payload')` to a map and flushes it every
100 ms as one pipeline of `HINCRBY usage:{tenant}:<yyyymmdd>` + `EXPIRE` 35 days. Counts that cannot be written are
dropped and reported (never on the request path). `readUsage` + `usageRange` (admin-api) read a range of UTC days.

Metrics: `ep_ratelimit_script_duration_seconds{algorithm}`, `ep_ratelimit_redis_calls_total{algorithm,outcome}`,
`ep_ratelimit_decisions_total{algorithm,decision}`, `ep_ratelimit_lease_requests_total{outcome}`,
`ep_ratelimit_lease_granted_tokens_total`, `ep_ratelimit_lease_local_hits_total{decision}`,
`ep_ratelimit_lease_expired_tokens_total`.

Tests:

- `pnpm test` runs the unit tests: the shared scenarios on the memory backend, plus fast-check properties.
- `make ratelimit-test-int` runs against Redis database 15: the scenarios on the Lua scripts, the Lua-vs-memory oracle
  (10 000 sequences per algorithm), 100 × 50 concurrent clients on one bucket, key expiry, and argument validation.
  It also runs `lease.lua` against its twin (5 000 sequences, mixed with direct calls on the same bucket) and 3 lease
  nodes on one bucket in real time.
