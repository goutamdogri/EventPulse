# The rate limiter (S5-F2, step 3a)

One interface, four algorithms, two backends. The code is in `packages/ratelimit`; the per-tenant token bucket at
ingest is built on it in step 4. The algorithm choice is recorded in [ADR 0014](../adr/0014-limiter-algorithm-and-placement.md).

## Interface

```ts
interface LimitSpec { ratePerS: number; burst: number; windowMs?: number }
interface Decision  { allowed; remaining; retryAfterMs; limit; resetMs; source: 'redis'|'local'|'lease'|'failopen'|'failclosed' }
interface RateLimiter { algorithm; consume(key, spec, cost = 1): Promise<Decision>; close() }
createLimiter('token' | 'fixed' | 'sliding' | 'sliding-log', { backend: 'redis', redis } | { backend: 'memory', clock })
```

- `key` is the tenant id. The spec is passed on every call, so a limit change (`config.changed`) takes effect on the
  next request, with no limiter state to migrate.
- `retryAfterMs` is exact: waiting that long and retrying the same request passes, and retrying 1 ms earlier does
  not (if nothing else happens in between). `-1` means it can never pass (`cost > burst`, or `cost > limit` for the
  window algorithms); the caller answers 413/400, not 429.
- Window algorithms: limit per window = `floor(ratePerS × windowMs / 1000)` (at least 1), with `windowMs` defaulting
  to 1000. They ignore `burst`.
- `LIMITER_ALGORITHM` (default `token`) picks the implementation. Every algorithm is a drop-in replacement.

## Why Lua and `TIME`

The check and the update must be one atomic operation. With a separate `GET` and `SET`, two nodes both read "1 token
left" and both spend it. A Lua script runs atomically on the Redis primary. Time comes from `redis.call('TIME')`
inside the script, not from the node, so nodes with skewed clocks still agree: one clock refills the bucket. This
works because Redis ≥ 5 replicates a script's *effects* (the written values), not the script, so a replica never
re-runs `TIME`. We run Redis 7.4.

Scripts are called with `EVALSHA`. After a Sentinel failover the new primary does not have them cached and answers
`NOSCRIPT`; `defineScripts` (`packages/redis`) then retries with `EVAL`.

**Test variant.** The same source, with the lines tagged `--@TEST` turned on when the script is loaded. Only this
variant uses `ARGV[4]` as the time, which makes tests deterministic. It also keeps keys alive for an extra hour, so
test time and wall time can differ. Production code never loads it, and a test checks that the production script
ignores a time argument.

## Integer math

All four scripts use integers only:

- Token bucket tokens are stored in **micro-tokens**.
- The rate is passed as milli-tokens per second, which equals micro-tokens per ms. So refill = `elapsed_ms × rate` is
  an integer.

Every intermediate value stays below 2^53, so it is exact in a Lua double. This is why the limits are `burst` ≤ 10^8,
rate ≤ 10^6 /s and window ≤ 1 day. Values are written with `string.format('%d')`, because Lua's default number
format keeps only 14 significant digits.

Each script has an in-memory TypeScript twin (`src/memory/algorithms.ts`) written statement for statement. The
oracle test runs 10 000 random (time, cost) sequences per algorithm through both and gets **identical decisions**:
allowed, remaining, retry and reset.

## Algorithms

| Algorithm | Redis keys (hash tag `{tenant}`) | State per tenant | Script work | Accuracy |
| --- | --- | --- | --- | --- |
| Token bucket (`token`) | `rl:tb:{t}` hash `t` (µtokens), `ts` (ms); TTL 2 × fill time | 1 hash, 2 fields | `HMGET` + `HSET` + `PEXPIRE` | exact for its model: at most `burst + rate × T` in any interval T |
| Fixed window (`fixed`) | `rl:fw:{t}:<floor(now/W)>` counter; TTL 2W from its first hit | 1 counter (2 around a boundary) | `GET` (+ `INCRBY`, `PEXPIRE` on the first hit) | up to **2 × limit** within < W at a boundary |
| Sliding window counter (`sliding`) | `rl:sw:{t}:<idx>`, `:<idx-1>`; TTL 2W | 2 counters | `MGET` (+ `INCRBY`, `PEXPIRE`) | approximate: assumes the previous window's requests were spread evenly |
| Sliding log (`sliding-log`) | `rl:sl:{t}` sorted set + `rl:sl:{t}:seq`; TTL 2W | one member **per admitted unit** | `ZREMRANGEBYSCORE`, `ZCARD`, `ZADD` × cost | exact; memory grows with the limit (the reference for R1) |

The window scripts receive a key *prefix* and append the window index themselves. Because of the `{tenant}` hash tag,
every key they build lands on the prefix's cluster slot (Stage 6).

### Token bucket

```
tokens = min(burst, tokens + elapsed × rate)          (all of it once elapsed ≥ fill time = burst / rate)
allowed  if tokens ≥ cost:   tokens -= cost
denied   retry = ceil((cost − tokens) / rate)          reset (until full) = ceil((burst − tokens) / rate)
```

- If time goes backwards (failover to a node whose clock is behind), the stored `ts` is kept. There is no refill, and
  the balance never goes negative.
- A denied request still writes the refilled balance. This changes nothing: refill is a function of time.

### The fixed-window 2× boundary

```
limit 10 per 1000 ms
              window k                         window k+1
  |--------------------------------|--------------------------------|
                          10 requests ▲ ▲ 10 requests
                               t = 999   t = 1001
  fixed window:   20 admitted within 2 ms (each window sees only its own 10)
  token bucket:   10 admitted (burst 10; 2 ms refills 0.02 tokens)
  sliding window: 10 admitted (at 1001: prev 10 × 999/1000 + cur ≥ 10)
  sliding log:    10 admitted (exact)
```

The test `fixed-window boundary` in `test/scenarios.ts` reproduces this on both backends.

### Sliding window counter

```
estimate = prev × (W − elapsed) / W + cur        compared as  prev × (W − elapsed) + (cur + cost) × W ≤ limit × W
```

Retry-After has a closed form:

- Within the current window: `d = W − elapsed − floor(r / prev)`, where `r = (limit − cur − cost) × W`.
- Otherwise, in the next window, `prev' = cur` and `cur' = 0`: `d = W − elapsed + (W − floor((limit − cost) × W / cur))`.

### Sliding log

An entry admitted at time `s` counts while `now − W < s`, that is until `now = s + W`. A request of cost `c` is
denied when `count + c > limit`. It can pass once the `(count + c − limit)`-th oldest entry has left:
`retry = score + W − now`. Members are `<now>:<seq>`, so equal timestamps never collide.

## Backends

- **Redis** (`RedisLimiter`): one `EVALSHA` per call, on a `hot`-profile client of the main Redis (`ep-main`,
  `noeviction`: limiter keys must never be evicted). Redis errors propagate to the caller; `ResilientLimiter` (step 6, below) applies the failure policy.
- **Memory** (`MemoryLimiter`): the twins. It has the same expiry semantics (`ExpiringMap`) and is bounded by
  `maxKeys` (100 000), so a flood of tenants cannot grow memory without limit. It is used as the oracle, in the
  property tests, as the local fallback (step 6), and as the local balance of the lease limiter (step 3b).

## The lease (two-level) limiter (step 3b)

`LeaseLimiter` takes blocks of tokens from the **same** bucket (`lease.lua`, key `rl:tb:{tenant}`, the same integer
math) and spends them in process. The decision is in [ADR 0015](../adr/0015-redis-vs-in-process-limiter.md).

```
consume(t, spec, cost)
  local balance >= cost                     allowed, no Redis call
  the last lease was short, refill due at X denied, Retry-After X - now, no Redis call
  otherwise                                 lease.lua: want = max(LEASE_SIZE, cost - balance) <= burst
                                            granted = min(want, whole tokens available); a partial grant is kept
                                            refill_ms = when the rest of `want` will be there -> X
                                            single-flight per tenant: waiters re-check the balance after the call
```

- **Size:** `LEASE_SIZE` (default 10), or adaptive with `LEASE_TARGET_MS` and `LEASE_NODES`: the size is
  ceil(observed local rate × target), clamped to [1, burst / nodes]. The rate is an EWMA with tau 1 s.
- **Expiry:** tokens unused after `LEASE_TTL_MS` (1 s) are dropped and never returned (`ep_ratelimit_lease_expired_tokens_total`).
- **Waiting for a whole lease** after a short grant is what keeps a saturated tenant at one Redis call per lease
  instead of one per refilled token. In the integration test (3 nodes at full speed) this took the calls from 4 008
  down to 410 for the same ~1 100 admitted tokens.
- **Bounds:**
  - over-admission in any interval: `rate × T + burst + nodes × (LEASE_SIZE + maxCost − 1)`, tested by fast-check
    with 1–4 nodes and against real Redis with 3 nodes;
  - under-admission: tokens of a dead node, or expired unused ones, are lost until the bucket refills;
  - Retry-After is when this node leases again, at most one lease's refill time.

## The benchmark harness (`tools/limiter-bench`)

`make limiter-bench ARGS="--algorithms fixed,sliding,token,sliding-log,lease --pattern bursty --tenants 100 --duration 30s --concurrency 64"`
replays one deterministic arrival schedule through each limiter in turn, against Redis database 15 by default. It
writes `docs/generated/limiter-bench/<run>-<pattern>.json` and prints a Markdown table.

| Measure | How |
| --- | --- |
| Accuracy | admitted vs two exact in-memory oracles replayed on the same send times: a sliding log (limit = rate per 1 s) and a token bucket (rate, burst); the most one tenant got in any 1 s |
| Redis cost | `INFO commandstats` delta per request: script calls, and every command including those run inside scripts |
| Memory | `MEMORY USAGE` of the keys of up to 50 tenants (`SCAN` by hash tag), average per tenant |
| Latency | `consume()` p50 / p99 / p999, client side |
| Redis CPU | `INFO cpu` delta, ms per 1000 requests |
| Bench health | how late requests left versus the schedule (p50 / p99) |

Patterns:

| Pattern | Traffic |
| --- | --- |
| `steady` | `factor` × rate per tenant (default 2) |
| `bursty` | 1 s on at twice that, 1 s off |
| `boundary` | `rate` requests in the last ms of each 1 s window and `rate` in the first ms of the next |
| `zipf` | Poisson arrivals, tenant shares ∝ 1 / (i + 1)^1.1 |

Smoke runs from step 3b (rate 50/s, burst 50):

| Run | token | fixed | sliding | sliding-log | lease |
| --- | --- | --- | --- | --- | --- |
| bursty, 100 tenants: admitted / script calls per request / bytes per tenant | 49 500 / 1 / 112 | 25 038 / 1 / 94 | 25 000 / 1 / 96 | 25 000 / 1 / 1 712 | 48 320 / 0.105 / 112 |
| boundary, 20 tenants: admitted / max in 1 s | 8 999 / 99 | 9 000 / **100** (the 2×) | 5 000 / 50 | 7 112 / 64* | 9 000 / 100 |

\* Client-side timestamps. Around a window edge, a request's time is uncertain by up to its latency, so even the
exact log can look above 50 here.

The token bucket admits about twice the sliding log in `bursty`. That is by design: `burst` (50) is spent again after
every idle second. The sliding window counter under-admits in `boundary` (5 000 vs the log's 7 112), because its
"evenly spread" assumption fails when traffic is bunched at window edges.

## At ingest (step 4, S5-F1)

`services/ingest-api/src/limits/`. An express middleware registered in `bootstrap.ts` after the metrics middleware and
before the JSON body parser, for `POST /v1/events` only:

```
metrics -> limits middleware ------------------------------------------------> per-request JSON parser -> Nest (guard, pipes, controller)
             1. authenticate (Bearer key -> KeyResolver, cached)    401
             2. limits = tenantConfig(tenant).limits (cfg cache)    401 unknown tenant (AUTH_SOURCE=postgres); store down -> 503
             3. Content-Length > min(max_payload_bytes, BODY_LIMIT) 413, Connection: close, nothing read
             4. limiter.consume(tenant, {rate_per_s, burst}), cost 1 429 + Retry-After
```

- **Before the body is parsed.** A denied request costs one key lookup (cached), one config lookup (cached) and one
  Lua call; its body is never read or parsed. A chunked body (no `Content-Length`) gets the tenant's limit as the
  body parser's `limit` (`perRequestJson`), so it is cut off with 413 while streaming.
- **Authenticate once.** The middleware sets `req.tenantId`; `ApiKeyGuard` sees it and does not resolve the key again.
  Other routes still authenticate in the guard.
- **Key:** `rl:tb:{tenant}` in `ep-main` (`REDIS_URL`, `noeviction`), through the limiter's own hot-profile client.
  All nodes share it, so the limit is per tenant, not per node (multi-node test below). The hash tag keeps a tenant's
  keys on one slot if Redis is ever clustered.
- **Cost model:** every request that passes authentication and the payload cap costs 1 token, whatever its outcome
  afterwards: a 400 (validation), a 409/422 or an idempotent replay (`Idempotent-Replayed: true`) also spend a token.
  Checking idempotency first would need the body. 401 and 413 cost nothing (they are refused before the bucket).
- **Limits come from Postgres** (`tenant_limits`, written by the admin API, step 1) through the tenant config cache
  (step 2b); a change reaches every node through `config.changed` (0.05-0.44 s measured, target 2 s). Without a tenant
  store (`AUTH_SOURCE=env`) every tenant gets `DEFAULT_TENANT_LIMITS` (100/s, burst 200, 64 KiB).
- **`RATE_LIMIT_ENABLED=false`** skips only the bucket; the payload cap stays (it is part of the same requirement).
- **Redis failing:** the failure policy of step 6 (below, ADR 0016). Other limiter errors (bugs) let the request through
  and are counted in `ep_ingest_limiter_errors_total`.
- `LIMITER_ALGORITHM` and `LIMITER_MODE` / `LEASE_*` select the limiter (ADR 0014, 0015); lease mode requires `token`.

Metrics: `ep_ingest_limit_check_duration_seconds{outcome}` (the whole middleware; `allowed`, `rate_limited`,
`payload_too_large`, `unauthorized`, `store_error`, `limiter_error`, `disabled`),
`ep_ingest_payload_rejected_total{tenant,by}`, `ep_ingest_limiter_errors_total`.

### The 429 contract and counting (step 5, S5-F3)

- **Responses** (`deny-response.ts`): 429 with `Retry-After` (ceil seconds, min 1), `RateLimit-Limit` (burst),
  `RateLimit-Remaining: 0`, `RateLimit-Reset` (seconds to a full bucket), `RateLimit-Policy: <burst>;w=<ceil(burst /
  rate)>`, body `{statusCode, error: "rate_limited", message, limit: {rate_per_s, burst}, retry_after_ms}`. Allowed
  requests get `RateLimit-Remaining`. The body prefix and headers are built once per (tenant, rate, burst) and written
  with `writeHead` + `end`: no Nest, no `JSON.stringify` per denial. 413 is `payload_too_large` both by header and
  while streaming (the exceptions filter maps the body parser's error); 503 stays load shedding / dependencies.
- **Prometheus:** `ep_ratelimit_requests_total{tenant,decision=allowed|denied}`,
  `ep_ratelimit_denied_total{tenant,reason=rate|payload|inflight}` (inflight: step 7). `allowed` = passed the check
  (also when `RATE_LIMIT_ENABLED=false` or the limiter failed open). The first `TENANT_LABEL_MAX` (500) tenants a
  node sees keep their label; later ones are `__other__`.
- **Durable usage** (`UsageRecorder`, `packages/ratelimit/src/usage.ts`): `HINCRBY usage:{tenant}:<yyyymmdd>
  allowed|denied|payload`, pipelined every 100 ms off the request path, TTL 35 days; unwritable counts are dropped
  (`ep_ingest_usage_dropped_total`). Read by `GET /v1/admin/tenants/:t/usage`. A chunked body cut off while
  streaming has already been counted `allowed` by the check and is counted `payload` too.
- **Logs:** no line per denial. `DENY_LOG_SAMPLE` (1000): the 1st, 1001st, ... denial of a tenant, and at most one line
  per tenant per second.

`make api-multi N=3` starts three nodes on :8000-8002 (no load balancer: clients round-robin); `make api-multi-stop`.

## Failure policy (step 6, S5-F4)

`ResilientLimiter` (`packages/ratelimit/src/resilient.ts`, [ADR 0016](../adr/0016-limiter-failure-policy.md)) wraps
the Redis limiter (direct or lease):

```
consume -> breaker open?  yes ------------------------------------------> fallback(breaker_open)
               | no
               v
           Redis (commandTimeout LIMITER_TIMEOUT_MS = 5 ms) -- error --> breaker.onFailure, fallback(timeout | conn)
               | ok
               v
           breaker.onSuccess; local state dropped if we were degraded; the Redis decision

fallback:  open -> allowed (source failopen)   closed -> LimiterUnavailableError (503)
           local -> MemoryLimiter token bucket at rate x f, burst x f (f = 1 / LIMITER_EXPECTED_NODES), source local
```

- The breaker is `packages/retry` `CircuitBreaker` (moved from ingest-api's Kafka producer): consecutive failures
  (5) or > 50 % failures in a 10 s sliding window (10 slots, at least 20 calls); one probe per
  `LIMITER_BREAKER_PROBE_MS`.
- The policy is set per instance: ingest `local`, the notifier's action limiter `open` (step 9a).
- Ingest: `closed` becomes 503 `limiter_unavailable` in the exceptions filter, and `/readyz` reports the limiter
  (Redis connected and breaker not open) only under `closed`. The limiter has its own client with the 5 ms
  `commandTimeout`; the usage counters use a separate background client.
- `ep_ratelimit_failovers_total{limiter}` counts Sentinel failovers the client followed.

Metrics: `ep_ratelimit_fallback_total{policy,reason}`, `ep_ratelimit_breaker_state{limiter}` (0 closed, 1 half-open,
2 open), `ep_ratelimit_redis_rtt_seconds{limiter}`, `ep_ratelimit_decisions_total{algorithm,decision,source}`,
`ep_ratelimit_failovers_total{limiter}`.

Tests: `packages/ratelimit/src/resilient.spec.ts` (each policy against a fake Redis that times out or refuses,
breaker transitions, the error-rate rule, fraction math) and `services/ingest-api/test/limiter-failure.e2e-spec.ts`
(Toxiproxy latency and cut for each policy, recovery, a Sentinel failover under load; numbers in ADR 0016 and
`docs/generated/limiter-failure.json`).

## Metrics

| Metric | Labels |
| --- | --- |
| `ep_ratelimit_script_duration_seconds` | `algorithm` |
| `ep_ratelimit_redis_calls_total` | `algorithm`, `outcome` (`ok` or `error`) |
| `ep_ratelimit_decisions_total` | `algorithm` (incl. `lease`), `decision` (`allowed`, `denied` or `impossible`), `source` (`redis`, `lease`, `local` or `failopen`) |
| `ep_ratelimit_fallback_total` | `policy`, `reason` (`timeout`, `conn` or `breaker_open`) |
| `ep_ratelimit_breaker_state` | `limiter` |
| `ep_ratelimit_redis_rtt_seconds` | `limiter` |
| `ep_ratelimit_failovers_total` | `limiter` |
| `ep_ratelimit_lease_requests_total` | `outcome` (`full`, `partial`, `empty` or `error`) |
| `ep_ratelimit_lease_granted_tokens_total` | — |
| `ep_ratelimit_lease_local_hits_total` | `decision` |
| `ep_ratelimit_lease_expired_tokens_total` | — |

## Tests

**Unit and property tests** (`pnpm test`, in memory):

- The scenarios, run on both backends: burst, refill, steady rate, cost > 1, cost above burst, fractional rates, time
  going back, exact Retry-After, the boundary.
- fast-check properties:
  - units spent in any interval ≤ `rate × T + burst`;
  - the token balance always stays within [0, burst];
  - Retry-After is exact from any state;
  - the sliding log never exceeds the limit in any window, and the fixed window never exceeds it within one window.

**Integration tests** (`make ratelimit-test-int`, Redis database 15):

- The same scenarios against the Lua test variant.
- The oracle: 4 × 10 000 sequences.
- 100 clients × 50 requests on one real bucket. One run admitted 116 of 5 000 in 84 ms, exactly the bound
  `burst + rate × elapsed`, and the token balance stayed ≥ 0.
- Key expiry.
- The production script ignores a time argument.
- Arguments are validated inside the script.

**Ingest e2e** (`make ratelimit-e2e`):

- S5-F3 in the same file: an exhausted bucket answers 429 with every header and the limits in the body; sleeping
  `Retry-After` seconds and retrying gets 202; the usage endpoint's day totals equal the Prometheus counters. The
  ingest Kafka-down suite runs one case with the limiter on: a tenant within its limit gets 503, not 429.


- `tests/correctness/test/rate-limit.e2e-spec.ts` (admin API + relay + ingest-api, `AUTH_SOURCE=postgres`): rate 10,
  burst 20, a burst of 30 gives exactly 20 x 202; 1 s later about 10 more; `max_payload_bytes` 413; raising and
  lowering the limit through the admin API is enforced within the invalidation target (0.05-0.44 s over three runs).
- `tests/isolation/test/multi-node.e2e-spec.ts`: 3 nodes, one tenant at 100/s burst 100, 500/s offered for 20 s.
  Direct: 2 099 admitted = 99.96/s after the burst, about 700 per node. Lease (size 10): 2 096 admitted (ideal 2 100,
  bound 2 130) with 809 lease calls.
