# ADR 0019: Notifier failures go through retry topics and a DLQ; per-endpoint breakers and non-blocking bulkheads

- **Status:** Accepted for Stage 5. To revisit with experiment R10 (webhook failures) and R14 (client retries).
- **Date:** 2026-12-04
- **Author:** Goutam Dogri
- **Stage:** 5, requirement S5-F8 (step 9c)
- **Affects:** `services/notifier`, `packages/retry` (`CircuitBreaker`, the delivery error classes), `packages/sink-common`
  (DLQ), `tools/dlq-replay`, `services/admin-api` (endpoint health), [notifier](../notifier.md),
  [failure policy](../failure-policy.md)

## Context

The notifier delivers alert actions to endpoints that tenants run. Those endpoints can be down for hours, slow,
hanging, rate limiting us, or rejecting the request forever. Three things must hold while that happens:
- one tenant's broken endpoint must not delay other tenants' alerts;
- a request a receiver rejects for good must not be retried forever;
- an alert must never be dropped silently.

Step 9b retried in process: a hung endpoint held a worker, and its partition, for every retry.

## Options

1. **Retry in process** (9b). Simple, but a failing action holds a worker for the whole backoff and blocks its
   partition. There is no durable record of "waiting to be retried".
2. **Retry topics + DLQ** (the Stage 3 sink pattern): `actions.retry.1..3` with growing delays, then `actions.dlq`.
   Waiting costs nothing, it survives restarts, and the record keeps its original bytes and where it came from.
3. **A delayed-job table in Postgres.** Durable and queryable, but it adds a polling engine next to Kafka, and the
   rest of the system already speaks retry topics.

For the dependency being down: a breaker per endpoint, or none (rely on timeouts and tiers). For isolation: per-node
caps that block the consumer, or caps that defer.

## Decision

1. **Retry tiers on Kafka.**
   - **Transient** (408, 429, 5xx, timeout, connection error) goes to `actions.retry.k+1`, due at `now + full-jitter(delay)`
     (`ACTION_RETRY_DELAYS_MS` 10 s / 60 s / 5 min), raised to the receiver's `Retry-After` if that is later.
   - **Permanent** (3xx, other 4xx, 410) goes to `actions.dlq` at once. Transient errors go there after tier 3, and so does
     anything older than `ACTION_MAX_AGE_MS` (24 h).
   - Each tier has its own consumer group. A record that is not due yet is **held in memory** until its
     `not_before` (its offset stays uncommitted) while the consumer reads on. Pausing the partition until the record
     is due, as first planned, blocks every record behind it: one dead endpoint's breaker deferrals (due minutes
     later) delayed other endpoints' retries on the same tier partition, seen in the e2e test. Past
     `NOTIFIER_MAX_DELAYED` (10 000) held records it falls back to pausing.
   - The original bytes, the first-consumed origin and the attempt count survive every tier (`retry.*` /
     `notifier.*` headers).
   - Dead letters reuse the sink's DLQ writer and `dlq_meta`, so the same `tools/dlq-replay` triages and replays them
     (`--source-topic actions.dlq`), with the idempotency key unchanged.
2. **A breaker per endpoint**, the shared `CircuitBreaker` (step 6).
   - **Opens** after 5 transient failures in a row, or when more than 50 % of at least 10 attempts in 60 s failed.
   - **Probes** once after 30 s, doubling to 5 min after each failed probe.
   - **While open**, actions for the endpoint are deferred to tier 1, due at `halfOpenAt`, **without using an attempt**:
     a dead endpoint cannot burn through an action's retries.
   - **Per instance:** each instance keeps its own live breaker and mirrors it to `endpoint_breaker_state`. The other
     instances and the admin API (`GET …/endpoints/:id/health`) see it; they do not share the decision.
3. **Bulkheads that never block consumption.**
   - **Caps:** a semaphore per endpoint (`max_concurrency`) and per tenant (`action_concurrency`), both tried
     without waiting. An action over a cap is deferred to tier 1 (`CAP_DEFER_MS`, not an attempt).
   - **Global back-pressure:** the only thing the consumer waits for is the global pool (`NOTIFIER_WORKERS`).
   - **Commits:** a partition's actions run concurrently, and its offsets are committed in order up to the first
     unfinished one (`CommitTracker`).
4. **At-least-once delivery, one effective delivery per key** (unchanged from 9b): `Idempotency-Key` on every attempt,
   and `action_log` skips a key delivered already.

## Consequences

- A hung endpoint holds at most `max_concurrency` workers for `timeout_ms` each. In the bulkhead test the other
  tenants' delivery p99 was 75–90 ms while one endpoint hung, against 77–116 ms without it; the hung endpoint never had
  more than its cap of 2 requests in flight.
- Deferrals must stay cheap: they do no database work, and back off per record (1 s doubling to 30 s). A first
  version queried Postgres on every deferral, and a stuck tenant's backlog visibly slowed the others' deliveries.
- **Order is not kept across a retry.** A RESOLVED can overtake a FIRING that is waiting on a tier. Receivers order by
  `seq` within an `alert_id` ([rule engine](../rule-engine.md#delivery-semantics)).
- A deferral re-publishes the record, so a long outage of one endpoint costs one Kafka write per action per
  `halfOpenAt` cycle, bounded by `ACTION_MAX_AGE_MS`.
- Per-instance breakers mean N instances may each send their own probe; that is acceptable at our scale.
- Retry and deferral records count against the topics' retention: the tiers keep at most a few minutes to hours.
