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

Metrics: `ep_ratelimit_script_duration_seconds{algorithm}`, `ep_ratelimit_redis_calls_total{algorithm,outcome}`,
`ep_ratelimit_decisions_total{algorithm,decision}`.

Tests:

- `pnpm test` runs the unit tests: the shared scenarios on the memory backend, plus fast-check properties.
- `make ratelimit-test-int` runs against Redis database 15: the scenarios on the Lua scripts, the Lua-vs-memory oracle
  (10 000 sequences per algorithm), 100 × 50 concurrent clients on one bucket, key expiry, and argument validation.
