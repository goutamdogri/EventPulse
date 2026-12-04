# ADR 0015: Direct Redis check by default, the token lease above a per-tenant rate, never local-only

- **Status:** Accepted for Stage 5. To revisit with experiment R5 (hot tenant key) and R1 (the full benchmark).
- **Date:** 2026-12-03
- **Author:** Goutam Dogri
- **Stage:** 5, requirement S5-F2 (step 3b)
- **Affects:** `packages/ratelimit` (`LeaseLimiter`, `lease.lua`), `tools/limiter-bench`, `services/ingest-api` (step 4:
  `LIMITER_MODE`), [limiter design](../design/limiter.md)

## Context

ADR 0014 chose a token bucket in Redis, one Lua script per request. That means one Redis round trip per ingest
request, and one key per tenant on one Redis node: a hot tenant's rate is capped by what one key on one node can
serve. The alternatives are to keep the count in each process, or a mix of the two.

## Options

1. **Direct:** one `token_bucket.lua` call per request.
2. **Lease (two-level):** each node takes a block of `LEASE_SIZE` tokens from the same bucket (`lease.lua`) and spends
   it locally. One call per lease, including when the tenant is saturated: after a short lease the node waits until
   a whole lease has refilled. Unused tokens are dropped after `LEASE_TTL_MS`.
3. **Local only:** an in-process bucket per node with `rate / nodes`.

## Evidence

`make limiter-bench`, Redis 7.4 on the dev host, rate 50/s and burst 50 per tenant, 3 simulated nodes for the lease,
`LEASE_SIZE` 10. Reports: `docs/generated/limiter-bench/lb20261203143747-bursty.json` (100 tenants, 10 s, 100 000
requests) and `lb20261203143845-boundary.json` (20 tenants, 10 s, 18 000 requests).

| | Direct token bucket | Lease (3 nodes, size 10) | Local only |
| --- | --- | --- | --- |
| Script calls per request (bursty / boundary) | 1 / 1 | **0.105 / 0.080** | 0 |
| Redis commands per request, inside scripts too | 5.0 | **0.53 / 0.40** | 0 |
| Redis CPU, ms per 1000 requests | 19.5 | **4.9 / 5.3** | 0 |
| Added latency p50 / p99 (bursty) | 0.44 / 2.24 ms | **0.001 / 0.50 ms** | ~0 |
| Admitted vs an exact token bucket on the same send times | 0.0 % | **−2.4 % / 0.0 %** | depends on balance: a tenant on one node gets `rate / nodes` |
| Worst-case over-admission | none beyond `burst + rate × T` | `+ nodes × (LEASE_SIZE + maxCost − 1)` (property and integration tests) | up to `nodes ×` the limit when nodes disagree on time or traffic shifts |
| Node dies holding tokens | — | its tokens are lost until the bucket refills (under-admits) | — |
| Redis down | failure policy (step 6) | the local balance keeps serving until it runs out, then the failure policy | unaffected |

Integration test (`packages/ratelimit/test/lease.int-spec.ts`): 3 nodes, rate 500/s, burst 100, 2 s at full speed
gave 1 099 admitted (ideal about 1 100, bound 1 130) with 410 Redis calls. That is 1 call per 2.7 admitted tokens,
because at saturation the three nodes split each refill. In the bench (100 tenants, half the traffic admitted) it is
about 1 call per 9.5 requests.

## Decision

- `LIMITER_MODE=direct` is the default for ingest (step 4). It is exact, and one script per request is cheap at our
  load (19.5 ms of Redis CPU per 1000 requests, so about 50 000 checks per Redis core-second).
- `LIMITER_MODE=lease` is recommended for a tenant above about **2 000 requests/s**, or when a single limiter key is
  shown to be hot. At that point a direct check is about 4 % of one Redis core for that tenant alone, and the key's
  node becomes the ceiling (R5 measures the real ceiling). Use `LEASE_SIZE` ≈ the tenant's per-node rate × 10 ms, or
  `LEASE_TARGET_MS=10` with `LEASE_NODES`. Keep `LEASE_SIZE × nodes` small next to the burst, because that is the
  over-admission bound.
- **Never local-only.** Its error grows with the node count and with uneven load balancing, and it has no shared
  bound at all.

## Consequences

- The lease limiter shares the direct bucket's key (`rl:tb:{tenant}`), so a fleet can switch mode node by node.
- With the lease, Retry-After is "when this node leases again". That is honest for the node but can be later than
  when the bucket really has a token (at most one lease's refill time: 200 ms for size 10 at 50/s). Direct mode keeps
  the exact Retry-After.
- Over-admission and under-admission are both documented and bounded, and the bound is tested.
- The bench measures with client timestamps. Around a window edge, a request's time is uncertain by up to its
  latency, so "max in 1 s" can exceed the limit even for the exact sliding log (64 vs 50 in the boundary run, p99
  latency about 4.7 ms). Experiment R1 compares the algorithms under longer runs.
