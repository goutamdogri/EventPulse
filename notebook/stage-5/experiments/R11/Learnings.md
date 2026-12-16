# R11 Learnings: alert storms and rate limiting what goes out

Stage 5 limits what comes **in**: the ingest rate per tenant. An alert storm is the opposite direction. One tenant
with thousands of rules, or one incident that trips many rules at once, makes the system produce thousands of
outbound actions in a single evaluation tick. Each one becomes:
- a row in `actions`,
- a row in `outbox`,
- a Kafka message,
- a webhook,
- an `action_log` row.

Without a bound, that tenant's storm sits in front of everyone else's alerts at every hop.

What EventPulse does about it ([build plan 9a.4](../../../../docs/plans/stage-5-server-build-plan.md), [failure policy](../../../../docs/failure-policy.md)):

- **A per-tenant action rate limit** in the rule engine. A token bucket in Redis, `act:<tenant>`, with
  `action_rate_per_min` tokens per minute and the same burst. Over the limit, the action is still **written**, with
  status `suppressed`, so nothing is silently lost. It is not enqueued. Instead, one "storm" summary action per tenant
  per minute tells the customer that N alerts were suppressed.
- **A per-tenant concurrency cap** in the notifier (`action_concurrency`, default 4). The second line: even
  unlimited actions can only take 4 workers at a time.
- **Fail open**: if Redis is down, every action is allowed. Dropping alerts is worse than a storm, and the notifier
  cap still bounds it.

See also: [R9](../R9/Learnings.md) (where the transitions come from) and [R10](../R10/Learnings.md) (the notifier's
bulkheads).

## Concepts

### Inbound vs outbound rate limiting

Inbound limits protect the system from a client. Outbound limits protect the receivers, and the system's own delivery
path, from the system itself. A storm is "self-inflicted load". The same token-bucket idea applies, but what happens
over the limit differs. A rejected event can be retried by the client, while a suppressed alert must be recorded and
summarised, never dropped.

### Where a storm costs

Follow one tick of N rules firing:

1. **Rule engine transaction**: 2N transitions (PENDING and FIRING), N alert states, N action rows. The limit does not
   remove these, because alert state must be correct and suppressed actions are still recorded. So Postgres pays for
   the storm in both variants.
2. **Outbox**: one row per *enqueued* action. The limit reduces these from N to about 60.
3. **Relay**: publishes the outbox in batches of 100 per cycle. A backlog of N rows takes N / (rows per second) to
   clear.
4. **Notifier**: reads the actions topic. Over the tenant cap, actions are deferred (re-produced to retry tier 1 with
   a growing delay) instead of delivered. The deferral churn and the held records are the notifier's queue.
5. **Receiver**: gets N webhooks, or about 60 plus one summary.

### Head-of-line blocking across tenants

Several things are shared by everyone: the engine's tick and transaction, the outbox table, the relay's batches, the
actions topic's partitions and the notifier's consumers. A quiet tenant's single alert written in the same tick as a
5000-action storm waits behind it wherever processing is in order. Its latency is the measure of how well a storm is
isolated.

### Storm summary

One action that says "N alerts were suppressed in this minute" instead of N actions. Its idempotency key is
`storm:<tenant>:<minute>`, so a replay names the same key and it is sent once.

### Token bucket refill

With 60 per minute and a burst of 60, a full bucket allows 60 at once, then 1 per second. Two storm windows 20 s apart
give about 60 + 20 enqueued actions.

## Signals and what they mean

- **Actions by status**: pending (enqueued), suppressed and storm. Their ratio is the limiter's effect.
- **Transitions written**: identical in both variants. The limit does not change alert state.
- **Engine commit time**: how long the storm's transaction takes. It delays every tenant evaluated in the same tick.
- **Outbox backlog** (unpublished rows, oldest age): outbox lag. It grows with the enqueued actions, not the rules.
- **Notifier lag and held records**: the notifier's queue depth.
- **Deferrals by reason**: `tenant_cap` means the notifier's own storm bound is working.
- **Drain time**: how long until the storm tenant's last action is delivered. Its customer waits this long for the
  last alert.
- **Quiet tenant end-to-end latency**: the impact on other tenants, from the window being produced to the webhook
  arriving.
- **Postgres inserts and commits**: the write cost.

## Pitfalls

- **Suppressed is not free.** Suppressed actions are still rows, so the limit protects the notifier and the
  receivers, not the engine's transaction.
- **The bucket lives in Redis across cells.** It must be cleared, or a second cell of the same tenant starts with an
  empty bucket.
- **One tick for everyone.** The quiet tenant is evaluated in the same engine tick as the storm, so its alert cannot
  be faster than the storm's commit. That is a design property worth measuring, not a test artefact.
- **Relay batch size.** At 100 rows per cycle the outbox drain rate is set by the relay's cycle time. A bigger batch
  changes the outbox numbers.
- **The receiver is instant here.** Real receivers are slower, which makes every notifier number larger (R10).
