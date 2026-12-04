# ADR 0016: Limiter failure policy: a 5 ms budget and a breaker in front of Redis, local fallback at ingest

- **Status:** Accepted for Stage 5. To revisit with experiment R3 (Redis failover under load).
- **Date:** 2026-12-03
- **Author:** Goutam Dogri
- **Stage:** 5, requirement S5-F4 (step 6)
- **Affects:** `packages/ratelimit` (`ResilientLimiter`), `packages/retry` (`CircuitBreaker`), `services/ingest-api`
  (`src/limits/`, `/readyz`), the notifier's action limiter (step 9a), [failure policy](../failure-policy.md),
  [limiter design](../design/limiter.md)

## Context

Every ingest request makes one limiter call to Redis before its body is read (ADR 0014). Redis can be slow (a
long command, a network blip, a failover in progress) or gone. The limiter must not turn that into slow ingest or
no ingest, and it must still give tenants some protection from each other. The PRD asks for a documented,
configurable policy: fail open, fail closed, or a local fallback.

## Options

| On a failed or slow limiter call | Tenant protection | Availability of ingest | Cost |
| --- | --- | --- | --- |
| **open:** allow | none while Redis is down: one tenant can take the whole node | full | nothing |
| **closed:** 503 + `Retry-After` | total (nobody gets in) | none: Redis becomes a hard dependency of ingest | nothing |
| **local:** an in-memory token bucket per tenant at `rate / nodes`, `burst / nodes` | approximate: exact if load is spread evenly over the nodes; a tenant pinned to one node gets 1/N of its limit | full | one bucket per active tenant per node (bounded, 100 000 keys) |

And in front of all three: how long to wait for Redis, and whether to keep asking it.

## Decision

1. **Timeout budget `LIMITER_TIMEOUT_MS` = 5 ms**, as the `commandTimeout` of the limiter's own hot-profile client
   (no retries, no offline queue). A healthy check takes 0.2-0.5 ms (ADR 0014), so 5 ms is 10× the normal p99 and
   still small next to the ingest request.
2. **A breaker** (`packages/retry` `CircuitBreaker`, shared with the Kafka producer and the notifier): opens after
   `LIMITER_BREAKER_FAILURES` (5) consecutive failures or more than 50 % failures in 10 s (at least 20 calls). While
   open Redis is not called at all, so requests pay no timeout; one probe every `LIMITER_BREAKER_PROBE_MS` (1 s)
   closes it again.
3. **`LIMITER_FAILURE_POLICY` per limiter instance** (`ResilientLimiter`), defaults:
   - **Ingest: `local`.** It keeps the protection between tenants without making Redis a hard dependency of ingest.
     `LIMITER_LOCAL_FRACTION` = 1 / `LIMITER_EXPECTED_NODES` (default 3). The local state is discarded as soon as
     Redis answers again; Redis is the only truth.
   - **Rule engine outbound actions (step 9a): `open`.** An alert must never be dropped because Redis is down; the
     notifier's per-tenant concurrency caps (step 9c) still bound the blast radius.
   - `closed` is available (for a deployment where over-admission is worse than refusing). It answers **503**
     `limiter_unavailable` + `Retry-After: LIMITER_FAILCLOSED_RETRY_S`, never 429: the tenant did nothing wrong. Under
     `closed` the limiter's Redis is part of `/readyz`, so a load balancer drains the node instead of it answering
     503s; under `open` and `local` it never is.
4. **Failovers are followed, not fought.** The Sentinel client reconnects to the new primary; the limiter counts
   `ep_ratelimit_failovers_total`. Replication is asynchronous, so the new primary may have older bucket states: a
   tenant may get one extra burst. Accepted (ADR 0014); R3 measures it.

## Evidence

`services/ingest-api/test/limiter-failure.e2e-spec.ts` (Toxiproxy in front of Redis, one node, tenant at 100/s burst
200; `docs/generated/limiter-failure.json`):

| Scenario | Result |
| --- | --- |
| 50 ms latency, 5 ms budget, `local` | 60 requests: p50 9.2 ms, p95 16.9 ms (whole request, Kafka included), never the 50 ms; 6 timeouts then the breaker; back on Redis 44 ms after the latency was removed |
| Redis cut, `open` | 250 of 250 accepted (beyond the burst of 200), `/readyz` 200 |
| Redis cut, `closed` | 30 of 30 are 503 `limiter_unavailable`, `Retry-After: 2`, p95 1 ms; `/readyz` 503; 202 again 1.5 s after Redis came back |
| Redis cut, `local` | 150 concurrent requests: 68 accepted (local burst 66 + refill), `/readyz` 200 |
| Sentinel failover during 20 s at 60 req/s, `local` | 1 200 requests, 0 failed, 0 refused; failover 1.1 s; 19 decisions made locally; back on Redis 1.5 s after the failover started |

## Consequences

- Ingest never waits more than 5 ms for the limiter, and nothing at all while the breaker is open.
- Under `local`, a tenant's effective limit during an outage is `nodes × limit / LIMITER_EXPECTED_NODES` if its load
  is spread evenly; with uneven balancing it can be lower (pinned to one node) or, if `LIMITER_EXPECTED_NODES` is
  smaller than the real node count, higher. Keep it equal to the node count.
- Decisions made without Redis are visible: `ep_ratelimit_fallback_total{policy,reason}`,
  `ep_ratelimit_decisions_total{source=local|failopen}`, `ep_ratelimit_breaker_state{limiter}`.
- In lease mode (ADR 0015) the local lease balance keeps serving first; the policy applies when a new lease fails.
- A failure that is not Redis (a bad spec: a bug) is not covered by the policy: it is rethrown and never opens the
  breaker.
