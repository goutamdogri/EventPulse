# C8 Learnings: outbox failure modes

The transactional outbox fixes the dual-write problem: instead of "change the database, then publish to Kafka" (two steps that a crash can split), the change and an outbox row commit in ONE database transaction, and a separate process, the relay, publishes the committed rows later. That moves the problem, it does not remove it: the relay itself now does two things that are not atomic, "send to Kafka" and "mark the row as sent". C8 is about what that relay does when it dies between its steps, and what happens when two relays run at once.

One cycle of the EventPulse relay (from `packages/outbox/src/relay.ts`):

1. **Claim**, in its own short transaction that commits at once: `attempts = attempts + 1` on the oldest `RELAY_BATCH_SIZE` (100) unpublished rows, picked with `FOR UPDATE SKIP LOCKED`. Committing this first means a later crash still leaves `attempts > 1` behind as evidence.
2. **Lock** the claimed rows again, inside the publish transaction (`FOR UPDATE SKIP LOCKED`, only rows still unpublished). Crash point `relay:before-publish`.
3. **Produce** every row (idempotent producer, `acks=all`, key = tenant id, an `outbox_id` header added) and wait until Kafka acknowledges all of them. Crash point `relay:after-publish-before-mark`.
4. **Mark**: `UPDATE outbox SET published_at = now()`. Crash point `relay:after-mark-before-commit`.
5. **Commit.** Only now is the row "published" for everybody else.

The relay wakes up when Postgres sends a `NOTIFY outbox_new` at a writer's commit (`LISTEN`), or every 200 ms otherwise. In the default `RELAY_MODE=single` only the relay holding a Postgres advisory lock runs cycles; a second one waits and takes over when the leader's database session dies.

See also: `notebook/stage-3/learning/outbox-and-inbox/1. the-dual-write-problem.md`, `2. the-transactional-outbox.md`, `3. relay-polling-vs-cdc.md`, `4. the-inbox-pattern.md`, `notebook/stage-3/learning/delivery-semantics/2. why-duplicates-are-inevitable-two-generals.md`, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Publish, then mark = at least once

The relay can send first and mark second, or mark first and send second. Mark first: a crash after the mark and before the send loses the row forever (at most once). Send first: a crash after the send and before the mark leaves the row unpublished, so the next relay sends it again (at least once). EventPulse picks send first, because a lost config change is silent and a duplicate can be detected. So a duplicate is not a bug of the relay; it is the price of never losing a row.

### Why "after the mark, before the commit" is the same as "before the mark"

The `UPDATE ... SET published_at` runs inside the publish transaction. If the process dies before `COMMIT`, Postgres sees the connection drop and rolls the transaction back, including the mark. For every other session the row was never marked. So the crash point between mark and commit behaves like the one between publish and mark: the batch was sent and will be sent again.

### What a crash before the produce costs

If the relay dies after the claim but before the produce, nothing reached Kafka. The rows stay unpublished (their lock goes away with the dead session) and the next relay publishes them once. The only damage is time: every row committed while no relay runs waits. The delay of a row is roughly "how long the relay was away" plus how long the new relay needs to start and connect to Postgres and Kafka.

### The batch is the unit of damage

A crash between produce and commit resends the whole batch, not one row. How big is a batch? It is the number of unpublished rows when the cycle starts, capped at `RELAY_BATCH_SIZE`. With `LISTEN` and a steady stream, the relay wakes at almost every commit and usually finds one or two rows. When rows have piled up (the relay was down, or Kafka was slow) the batch is full: 100 rows.

### attempts > 1 is an upper bound, not a count of duplicates

`attempts` is increased at the claim, before anything is sent. So `attempts > 1` means "claimed more than once", which covers: crashed after sending (a real duplicate), crashed before sending (no duplicate), and, with two relays, claimed by both but sent by only one (no duplicate). `ep_outbox_republished_total` counts published rows with `attempts > 1`, so it can be larger than the real number of duplicates. The real number can only be seen by a consumer that looks at `event_id`.

### SKIP LOCKED and two relays

`FOR UPDATE SKIP LOCKED` lets a query skip rows another transaction has locked instead of waiting for them. It is how several workers share one queue table without blocking each other. With two relays and no leader lock, relay A can take rows 1 to 100 while relay B takes rows 101 to 200. Both send at the same time. Each relay sends its batch in id order, but nothing orders A's batch against B's batch.

### Why two relays can reorder one tenant

Kafka keeps order only inside one partition, in the order the broker appends. All changes of one tenant have the same key, so they go to the same partition. If B's produce request for that partition reaches the broker before A's, the tenant's version 15 is appended before version 12. No relay did anything wrong; the order between two independent producers is simply not defined. With batches of 100 rows over 10 tenants, one batch holds about 10 changes of each tenant, so one lost race can put about 10 old changes behind newer ones for every tenant.

### Advisory lock: one active relay

`pg_try_advisory_lock(key)` takes a lock that is just a number, held by a database session. Only one session can hold it. The relay that holds it publishes; the other checks again every second. If the leader is killed, its TCP connection closes, Postgres ends the session and releases the lock, and the standby takes over at its next check. That keeps one tenant's changes in version order on the topic, at the cost of only one relay doing work.

### The consumer still has to protect itself: dedup and applyIfNewer

Because the relay is at least once (and unordered in multi mode), a consumer of `config.changed` must:

- remember the `event_id`s it has applied and skip a copy (a duplicate), and
- keep the highest `version` it has applied per tenant and ignore anything older (stale). Every event is a full snapshot of the config, so skipping an older one loses nothing.

This is `applyIfNewer` in `packages/outbox/src/apply.ts`. With it, duplicates and reordering change nothing about the final state; without it, a duplicate applies a change twice and a late message overwrites a newer config with an older one.

### Order violation (how C8 counts it)

For one tenant, a message is an order violation if its `event_id` is new and its version is lower than a version already read for that tenant. A republished copy is not counted (it is a duplicate). This is the same rule as `orderViolations()` in `tests/correctness/src/outbox.ts`. The "depth" of a violation is how many versions back it is: 1 means two neighbours swapped, about 10 means a whole batch of that tenant came after the next batch.

### Lost vs late

Lost means a committed row never reaches Kafka. Late means it reaches Kafka after some delay. The outbox claims: never lost, possibly late, possibly more than once. C8 checks "never lost" by comparing the committed rows of the trial with the different `event_id`s the consumer read, and by checking that each tenant's versions from 1 to the highest have no gap.

### SIGKILL as a crash

SIGKILL cannot be caught: the process gets no chance to finish its batch or release anything. Only the kernel (open sockets closed) and Postgres (session ended, transaction rolled back, locks and the advisory lock released) clean up. A graceful SIGTERM would let the relay finish the batch and commit, which is not a crash.

## Signals and what they mean

- **Duplicates at the consumer** (`ep_c8_duplicates_total`): messages whose `event_id` was read before. Cumulative per trial. It should equal the rows of the batch that was in flight when the relay died after sending; 0 means nothing was sent twice.
- **Order violations at the consumer** (`ep_c8_order_violations_total`, `ep_c8_reorder_depth_max`): cumulative per trial. Any value above 0 with a single relay would be a real bug.
- **Oldest unpublished age** (`ep_outbox_oldest_unpublished_age_seconds`): instantaneous. Near 0 when a relay keeps up; grows one second per second when no relay publishes. It is the "stuck" signal of the runbook. It is computed by a relay process, so when the only relay is dead somebody else must report it (in C8 a relay with publishing turned off).
- **Unpublished rows** (`ep_outbox_unpublished`): instantaneous; grows at the write rate while no relay publishes.
- **Published / republished rows** (`ep_outbox_published_total`, `ep_outbox_republished_total`): cumulative per relay process. A killed relay's counters die with it.
- **Rows per batch** (`ep_outbox_relay_batch_rows`): a histogram, one sample per published batch. The size of what a crash would resend.
- **Claims lost** (`ep_outbox_relay_claim_lost_total`): cumulative; rows claimed but taken by the other relay. Only in multi mode. Explains `attempts > 1` without a duplicate.
- **Leader** (`ep_outbox_relay_is_leader`): 1 on the relay that publishes. Two 1s in single mode would mean two leaders.
- **Delay in Postgres** (`published_at - created_at`): exact per row. `created_at` is the time the writer's transaction started, so it includes the commit itself.
- **Relay cycle failures** (`ep_outbox_relay_cycle_failures_total`): cycles rolled back because Kafka or Postgres failed. A crash is not a cycle failure (the process is gone before it can count anything).

## Pitfalls

- **Counting duplicates on the relay side.** `ep_outbox_republished_total` overcounts (before-publish crashes, multi mode claims). The number that matters is read at the consumer.
- **The killed relay takes its metrics with it.** Its last published count is gone, and while it is dead it reports no backlog. Panels must not rely on the relay that is being killed.
- **A steady crash resends very little.** With `LISTEN` at 50 rows/s a batch is usually one row, so "a duplicate exists" is the finding, not its size. The backlog crash shows the worst case (a full batch).
- **Reordering needs overlap.** Two relays reorder only when their publishes of the same tenant overlap in time. A steady stream with one change per tenant every 200 ms and cycles of a few ms gives almost no overlap; a backlog gives a lot. Mixing both in one number hides where the violations come from, so they are split by phase.
- **Time to start the new relay is part of the delay.** Node start, Postgres connect, Kafka producer connect: about a second or two that is not "relay down" in the script's sense but still delays rows.
- **Fresh tenants per trial.** Versions must start at 1 to check for gaps; reusing tenants across trials would make the gap check meaningless.
- **Leftover rows for a deleted topic.** An outbox row whose topic no longer exists can never be published: a relay without a topic filter would retry it forever. Trial rows must be removed with their topic.
- **The console consumer lives inside the container.** Killing the `docker exec` client on the host does not stop the Java process inside the broker container; it has to be stopped there.
