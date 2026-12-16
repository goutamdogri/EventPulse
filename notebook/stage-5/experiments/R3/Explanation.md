# R3 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

ADR 0016 picked `local` as the ingest limiter's failure policy and accepted that a failover "may give a tenant one
extra burst", but its only evidence was a forced (graceful) Sentinel failover at low load. R3 kills the Redis primary
under load, once per policy, and measures what each policy costs. It counts the requests refused under closed, the
requests over-admitted under open and local, and the time until everything is normal again. With these numbers I can
defend the policy choice in concrete requests, and check whether "one extra burst" is the right description.

## Hypothesis

- Killing the primary causes a few seconds without the limiter's Redis. The length is set by Sentinel's detection
  (`down-after-milliseconds` = 3 s) plus the election, then by the client's reconnect and the breaker's probe.
- During that gap, the policy decides: open over-admits (no limit), closed refuses everyone (503), local keeps
  roughly the limit.
- After recovery, the tenant gets a fresh burst. My idea is that this is not because the promotion lost the bucket
  state (replication on one host is only milliseconds behind). It is because the bucket kept refilling in Redis while
  the decisions were made elsewhere. So under local the tenant gets two bursts per outage, one from the new local
  bucket and one from Redis.

## Predictions (written before the run)

Notation: T = the gap in Redis decisions (`redis_back_ms - redis_away_ms`); r3_hot: limit 50/s, burst 100, offered
200/s; ideal over 105 s = 100 + 50 x 105 = 5 350 admitted.

1. **Promotion time (`promotion_ms`, kill to Sentinel's new primary): 3.2-4.5 s.** That is 3 s down-after, plus the
   quorum and leader election and the promotion (step 6's forced failover, without detection: 1.1 s). The same for
   every policy: the policy does not affect Sentinel.
2. **Decisions leave Redis (`redis_away_ms`): under 0.5 s** after the kill (the first poll after it; 200 req/s means
   one request every 5 ms).
3. **Decisions come back (`redis_back_ms`): 4-7 s** after the kill. That is the promotion plus the client's reconnect
   retry plus up to one breaker probe interval (1 s). So **T ≈ 4-6 s**, the same within ±1 s for all policies.
4. **Over-admission of r3_hot (`hot_excess` = admitted - 5 350):**
   - open: (200 - 50) x T + 100 (fresh Redis burst) ≈ 150 x 5 + 100 ≈ **+850** (range +700 to +1 000 for T = 4-6 s).
   - local: + 100 (the new local bucket starts full; fraction 1 with one node) + 100 (Redis burst on return) ≈
     **+200** (±60). Two bursts for one outage.
   - closed: -50 x T (nothing admitted in the gap) + 100 (Redis burst on return) ≈ **-150** (range -200 to -50). Its
     refill is legitimate (the tenant really got nothing).
5. **Availability for r3_good (20/s, well within its limit):**
   - open and local: `good_not202` = **0**. The idempotency store fails open, so nothing is refused.
   - closed: ≈ 20 x T ≈ **80-120** 503s, i.e. 1-2 % of its 2 100 requests over the run.
   - r3_hot under closed: `hot_503` ≈ 200 x T ≈ **800-1 200**.
6. **Latency of r3_good in the fault window (`good_p99_fault_ms`):** a short spike to **≈ 50-110 ms** (the
   idempotency command timeout of 50 ms, once or twice before its breaker opens, plus the 5 ms limiter budget). That
   is against a pre-window p99 of tens of ms. Within a second of the breakers opening, latency is back to normal even
   though Redis is still down.
7. **Lost writes:** the replica is milliseconds behind, so the post-failover bucket differs from the dead primary's
   by at most a few tokens. I do not expect to see this separately from the refill burst.
8. **Fallbacks:** open and local: about one fallback per request in the gap (≈ 200 x T + 20 x T ≈ 1 000). closed: the
   same number, all answered 503. `idem_fail_open` ≈ the admitted requests in the gap (open ≈ 1 100, local ≈ 350,
   closed 0).
9. **What I expect NOT to change:** exactly one failover followed per run (`ep_ratelimit_failovers_total` +1), and no
   `other` responses (no timeouts at k6's 5 s; nothing waits longer than the budgets).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | a fresh ingest-api per run on :8001, `REDIS_MODE=sentinel`, `LIMITER_FAILURE_POLICY=<policy>`, `LIMITER_EXPECTED_NODES=1`, token bucket direct, other budgets default (limiter 5 ms, breaker 5 failures / 1 s probe, idempotency open, command timeout 50 ms); pinned to cpus 0,6 |
| Redis             | ep-main: primary + replica (async replication) + 3 Sentinels, down-after 3000 ms, failover-timeout 10 s, quorum 2 |
| Fault             | `docker kill` of the current primary at 30 s, `docker start` at 75 s (it returns as a replica) |
| Sysctls           | none changed |
| Route / generator | `POST /v1/events`; k6 `constant-arrival-rate`: r3_hot 200/s (limit 50, burst 100), r3_good 20/s (limit 100); pinned to cpus 1,2,3,7,8,9; window tags pre / fault (30-45 s) / after |
| Matrix            | 3 policies (open, closed, local) x 3 repeats, rotated; 105 s each plus a replica resync wait; about 25 min; a 0.25 s timeline poller in every run (one /metrics GET + one Sentinel query) |
| Dashboard         | [R3 - Redis failover](../../../../infra/observability/dashboards/stage-5/R3%20-%20Redis%20failover.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Preflight: all five Redis containers running, a primary known to Sentinel, a healthy replica, admin-api up. Seed
   the two tenants.
2. For each repeat and policy (rotated):
   - wait for a healthy replica;
   - start the node and rest 5 s;
   - start the poller and run k6 for 105 s, with the kill at 30 s and the restart at 75 s;
   - write one `summary.tsv` row: the times from the timeline, the counts per tenant, status and window from k6, the
     latency per window;
   - stop the node.
3. At the end: fail back to ep-redis.
4. Headline numbers per policy: median and range of 3 repeats of `hot_excess`, `good_not202`, `redis_back_ms`. The
   promotion time is pooled over all 9 runs (it does not depend on the policy).
5. Discard criteria, decided now:
   - no healthy replica at the kill;
   - more than one failover in the run;
   - k6 dropped iterations > 0;
   - `other` responses > 0 in the pre window;
   - the poller missing more than 2 s of samples around the kill (the times cannot be read).

   A discarded run is re-run, not dropped silently.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
