# R10 Learnings: webhook failures, bulkheads, circuit breakers and the DLQ

The notifier sends webhooks to endpoints that customers own. Some of those endpoints will be down, slow, or broken in
ways that never answer. The question is not whether they fail but what their failure costs everyone else. The notifier
has a fixed pool of workers (32 deliveries in flight). If one tenant's dead endpoint can take all 32, every other
tenant's alerts wait behind it. That is the classic "noisy neighbour", here caused by a *slow* neighbour.

The defenses, all in `services/notifier` ([ADR 0019](../../../../docs/adr/0019-notifier-retries-breakers-bulkheads.md), [failure policy](../../../../docs/failure-policy.md)):

- **Timeouts**: connect 2 s, then the endpoint's `timeout_ms`. A request that never answers costs at most this long.
- **Bulkheads**: caps per endpoint (`max_concurrency`, default 2) and per tenant (`action_concurrency`, default 4).
  An action over its cap is put back on a retry topic without being attempted. A bad endpoint can occupy at most 2
  workers, whatever happens.
- **Circuit breaker** per endpoint: after 5 failures in a row (or more than 50 % over a window), stop calling it. Its
  actions are deferred without using up their attempts. After a cooldown one probe is let through, and the cooldown
  doubles each time the probe fails.
- **Retry tiers**: transient failures (5xx, timeout, connection) go to `actions.retry.1..3` with growing delays, then
  to the DLQ. Permanent ones (4xx) go to the DLQ at once.
- **DLQ and replay**: nothing is dropped silently. Once the endpoint is fixed,
  `dlq-replay --source-topic actions.dlq` re-injects the dead letters with the same idempotency key, so a key already
  delivered is skipped.

See also: [R9](../R9/Learnings.md), which comes before this one (where actions come from), and
[Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Worker pool exhaustion

A pool of N workers, each holding a request for T seconds, can finish at most N / T requests per second (Little's
Law). With 32 workers and a 15 s timeout, that is 2.1 per second. A bad tenant sending 20 per second would need
20 × 15 = 300 workers. It takes all 32, and any healthy tenant's request waits for one to come free.

### Bulkhead

The name comes from ships: the hull is split into compartments, so one leak floods one compartment and not the ship.
Here each endpoint and each tenant gets its own compartment of the worker pool. The cost is that a tenant can never
burst beyond its cap, even when the pool is idle.

### Circuit breaker states

- **closed**: calls pass and failures are counted.
- **open**: no calls; the actions are deferred.
- **half-open**: one probe. If it succeeds the breaker closes; if it fails, it opens again with double the cooldown.

The breaker protects both sides. The endpoint is not hammered while it is down, and the notifier does not waste
workers and attempts on calls that will fail.

### Retry budget and the DLQ

Each action has 1 + 3 attempts. Without a breaker, a fast-failing endpoint (500 in a millisecond) burns all 4 attempts
in the sum of the tier delays (seconds here, minutes in production). The action then lands in the DLQ even though the
endpoint may come back soon after. With a breaker, deferrals do not count as attempts, so the actions simply wait for
the recovery.

### Permanent vs transient

A 400 means "your request is wrong", and retrying it is pointless. It goes to the DLQ at once and never opens the
breaker: a bad request does not mean the endpoint is unavailable. Replaying it only makes sense after something was
fixed (here, the endpoint's behaviour).

### Time to recovery

There are two numbers:
- **first success after the fix**: when the notifier notices. With a breaker this waits for the next half-open probe.
- **backlog drained**: when every waiting action is delivered. Deferred actions back off (1 s doubling to 30 s per
  deferral), so a long outage leaves actions sleeping for up to 30 s after the fix.

## Signals and what they mean

- **Healthy p99 latency, baseline vs under fault**: the bulkhead verdict. "Within 2× baseline" means isolated;
  seconds means the pool was shared.
- **Workers busy**: how much of the pool the bad endpoint holds. A cap of 2 means at most 2.
- **Attempts by outcome**: transient attempts show the retry volume, which is load sent to a broken endpoint.
- **Deferred by reason**: `breaker`, `endpoint_cap` and `tenant_cap` are the protections at work, costing no attempt.
- **Breaker transitions**: how many times it opened, and when it closed.
- **DLQ growth by reason**: what will need a replay.
- **First OK after fix, drained after fix**: time to recovery.
- **Replay delivered vs effective / duplicates at the receiver**: replay safety. Each key should be delivered once.

## Pitfalls

- **Scaled timers.** Retry delays (1 / 3 / 6 s) and breaker cooldowns (3 s up to 15 s) are much shorter than in
  production, so the shapes are right but the absolute times are not. The production DLQ needs about 6 minutes of
  outage, not 10 s.
- **The latency histogram has no tenant label.** Per-tenant latency comes from the receiver's own records. The
  Prometheus panel mixes the healthy and the bad tenant.
- **Healthy tenants need room in their own caps.** Otherwise their own cap defers them and adds a second of latency,
  which measures the cap, not the neighbour.
- **Keyed by endpoint.** Actions are keyed by endpoint, so a healthy endpoint may share a Kafka partition with the bad
  one. The notifier runs a partition's actions concurrently, but they still need workers.
- **A hung request stays hung after the fix.** The sim's mode applies when a request arrives. Requests already hanging
  wait for their timeout, which is up to 15 s unprotected.
