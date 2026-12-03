# Multi-tenant isolation (Stage 5, S5-F10)

**Claim:** while one tenant floods the ingest API, every other tenant's ingest p99 stays within **20 %** of its
baseline. It is stated on numbers from `tests/isolation/test/noisy-neighbor.e2e-spec.ts`
(`make isolation-test [SHORT=1]`, report `docs/generated/test-reports/isolation.json`), never without them.

## How it is measured

- **One ingest node** (`AUTH_SOURCE=postgres`, limits from the admin API). 5 normal tenants at 40 req/s each, and one
  flood tenant whose limit is 20 req/s, offered **50 ×** that (1 000 req/s) from its own process. Normal tenants are
  driven from the test process.
- **Latency at the client**, open loop: each request's latency counts from its *scheduled* send time, so a slow
  server cannot hide behind a client that waits (no coordinated omission). Only 202s count. The server's own view
  is `ep_http_request_duration_seconds{route,tenant,status_class}`.
- **Three phases**, each on a fresh node: 5 s of discarded warm-up at the phase's normal rates (a fresh node's
  first seconds are Kafka connections and JIT, not isolation), then 60 s (20 s with `SHORT=1`):
  1. **baseline:** normal tenants only;
  2. **flood, limits off:** `RATE_LIMIT_ENABLED=false`, the "before", recorded and not asserted;
  3. **flood, limits on:** the claim.
- **Pass:** for every normal tenant, `p99(flood, on) <= p99(baseline) × 1.2`; normal tenants see zero 429s and zero
  5xx; the flood tenant's accepted rate after its burst is within 10 % of its limit.
- **Also recorded:** API CPU (`process_cpu_seconds_total`), Redis CPU (`INFO cpu`, the whole server: includes
  anything else running on it), events written per partition, and limiter denials.

## Results (dev host, one node, 60 s phases, `isolation.json` of 2026-12-03)

| | baseline | flood, limits off | flood, limits on |
| --- | --- | --- | --- |
| Normal tenants' p99 (all 5 within 1 ms of each other) | 85.6 ms | 93.1 ms (+9 %) | **72.6 ms (−15 %, within the bound)** |
| Normal tenants' p50 / p95 | 11.7 / 65.9 ms | 13.0 / 75.7 ms | 10.6 / 61.1 ms |
| Normal tenants' 429 / 5xx | 0 / 0 | 0 / 0 | **0 / 0** |
| Flood tenant accepted | – | 999 req/s (all of it) | **20.3 req/s** (limit 20) |
| API CPU | 15.7 % | 59.7 % | 29.2 % |
| Events on the flood tenant's partition | – | 60 000 | 1 220 |

Two 20 s runs (`SHORT=1`): baseline 76 ms, limits off 115 ms (+50 %), limits on 79 ms (+3 %); and baseline 234 ms,
limits off 264 ms (+13 %), limits on 172 ms (−26 %). Absolute p99 on this shared dev host moves a lot from run to
run (76 to 234 ms for the same baseline), so only phases of the same run are compared, and the claim is the ratio.

What this shows, and what it does not:

- With limits on, the flood costs the node about 13 % CPU (29 % vs 16 %): 58 780 cheap 429s
  (`denied-path.bench.spec.ts`: the limit check of a denial is p99 0.016 ms, middleware only, without the HTTP stack) and 1 220 accepted events.
  The other tenants' latency does not move beyond noise: limits-on p99 came out between 3 % above and 26 % below
  baseline in three runs, i.e. the phase-to-phase variation is of the same size as the bound. p99 here is dominated
  by Kafka batching and acks (`acks=all`) and by what else the host is doing. That is why a run is only trusted
  with its limits-off phase next to it, and why R2 repeats it on dedicated hosts.
- With limits off, the flood takes 60 % of a core and writes 60 000 events to its partition. Normal tenants are
  hurt (+9 to +50 % p99) but not yet broken at 1 000 req/s on one node. The flood tenant's partition grows 50 ×
  faster, which matters to the consumers downstream (the sink and the processor), not to ingest latency.
- All normal tenants have nearly the same p99 because they share the producer's micro-batches; the tenants are
  not isolated from each other *inside* a batch, only by what reaches it.

## What is protected

| Resource | By | Bound |
| --- | --- | --- |
| Ingest CPU (per request work) | rate limit before the body is read (step 4); the denied path is pre-serialized (step 5) | the check of a denial: p99 0.016 ms (middleware only) |
| Node in-flight capacity | per-tenant bulkhead `limits.max_inflight` (default 64) → 429 `inflight`; node guard `INGEST_MAX_INFLIGHT` (4 096) → 503 `node_overloaded` | one tenant can hold at most `max_inflight` requests on a node |
| Kafka (events produced, the producer queue) | the rate limit; `ep_ingest_queue_tenant_messages{tenant}` and `ep_ingest_queue_top_tenant_share` show each tenant's share of the producer queue | `rate × T + burst` events per tenant |
| Redis | one Lua call per request, or one lease per `LEASE_SIZE` (ADR 0015); the failure policy (ADR 0016) | – |
| Body size | `max_payload_bytes` (413 before reading) | per tenant |

## Known gaps (for R2)

- **Large payloads within the rate:** bounded only by `max_payload_bytes`. A tenant at its rate with maximum-size
  bodies costs more bytes per request than one with small bodies; cost is 1 token either way. Weighted cost by
  bytes is possible (`cost` in the limiter) but not used.
- **High key cardinality** (many distinct users, sessions or types) is not limited in Stage 5. It costs nothing at
  ingest but grows state downstream (the processor, ClickHouse). The `high_cardinality` k6 variant exists to
  measure it.
- **Per-node bulkhead:** `max_inflight` is per node, so a fleet allows `nodes × max_inflight`.
- **No fairness inside the producer queue:** the plan's optional knob stays off. The queue share is measured, not
  enforced; a tenant within its rate can still fill the batches.
- **One node, one host:** client, flood and server share the machine. Experiment R2 repeats this on separate hosts,
  with several nodes and with `HONOR_RETRY_AFTER=1` clients.

## Load harness (k6)

`loadtests/k6/multi-tenant.js`. Tenants and keys come from `scripts/seed-isolation-tenants.sh` (`make
seed-isolation-tenants`), which writes them to `.run/isolation-tenants.env`.

- **Scenarios:** `normal_i` (one per key, `NORMAL_RPS`) and `flood` (`FLOOD_MULTIPLIER × FLOOD_RATE`, from
  `FLOOD_START` for `FLOOD_DURATION`).
- **Variants:** `VARIANT=big_payload` and `high_cardinality` send within the flood tenant's rate.
- **Retry-After:** clients honor it with `HONOR_RETRY_AFTER=1` (`lib/retry-after.js`).
- **Output:** `handleSummary` writes per-tenant p50/p95/p99 and status counts to
  `loadtests/k6/results/multi-tenant-summary.json`.
- **Several nodes:** `BASE_URLS` round-robins over them (`make api-multi`).
