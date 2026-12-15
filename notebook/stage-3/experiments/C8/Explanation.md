# C8 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The outbox moves the dual-write problem from the API into the relay, and the relay also does two things that are not atomic: send to Kafka, then mark the row. I want to see what each kind of relay crash really costs (a late row, a duplicate, or a lost row) and what happens to one tenant's order when two relays run without the leader lock. That tells me whether "at least once, never lost, in order with one relay" in `docs/delivery-guarantees.md` holds, how big the duplicates are that a consumer must absorb, and why every `config.changed` consumer still needs `event_id` dedup and `applyIfNewer` even though the outbox is "transactional".

## Hypothesis

- Killing the relay **before it produces** only delays rows: nothing reached Kafka, the claimed rows stay unpublished and the next relay sends them once. The delay is about the time no relay was running.
- Killing it **after Kafka acknowledged the batch but before the mark is committed** (`after-publish-before-mark` and `after-mark-before-commit`) publishes that batch twice. The mark is inside the publish transaction, so a crash before COMMIT rolls it back and both points behave the same. The number of copies is exactly the size of the batch in flight.
- Nothing is ever lost, in any case.
- `attempts > 1` (and so `ep_outbox_republished_total`) counts rows claimed more than once, which is more than the real duplicates.
- With **two relays and `SKIP LOCKED`** (`RELAY_MODE=multi`), each relay sends its own batch in id order, but the two batches race to the same partitions, so one tenant's changes can reach the consumer out of version order. With the advisory lock (`single`) they cannot.

## Predictions (written before the run)

The input of every trial: 50 PUTs/s for 60 s over 10 tenants = 3,000 outbox rows, one change per tenant every 10 / 50 = 0.2 s.

1. **Batch size in steady state is 1 row (sometimes 2).** Commits come every 1 / 50 = 20 ms. One relay cycle (claim, lock, produce with `acks=all` and `linger.ms=5`, mark, commit) should take about 5 to 10 ms, less than 20 ms, and `LISTEN` wakes the relay at each commit, so a cycle usually finds the one row that just committed. In a backlog trial the first batch is full: no relay for 20 s = 50 x 20 = 1,000 rows waiting, and the relay takes min(1,000, 100) = 100.
2. **before-publish: 0 duplicates, 0 lost, but `retried` = the batch.** The consumer reads every event_id once (`duplicates` = 0, `max_copies` = 1). Postgres shows `retried` (attempts > 1) = `batch_at_crash` (about 1 in steady, 100 in backlog) and `kafka_at_kill` = `published_at_kill` (nothing extra in Kafka).
3. **after-publish-before-mark and after-mark-before-commit: duplicates = the batch, exactly.** `duplicates` = `batch_at_crash` = `kafka_at_kill - published_at_kill`: about 1 in a steady trial, 100 in a backlog trial; `max_copies` = 2. The two points give the same numbers (the mark is rolled back with the session). 0 lost, 0 order violations (a resent copy is a duplicate, not a violation).
4. **The delay is the dead time plus a restart.** Steady: the relay dies at about 20 s, the new one starts 10 s later and needs about 1 to 2 s (node start, Postgres and Kafka connect) before it publishes, so the worst row waits about 10 + 1.5 = 11.5 s (I expect 11 to 13 s for `delay_max_s` and the peak of the oldest unpublished age). Backlog: the oldest row was created at 0 s, relay A starts at 20 s and dies about 1 s later, the new relay starts at about 21 + 10 = 31 s and publishes at about 32.5 s, so `delay_max_s` about 32 s (31 to 35 s). The p50 delay of a trial stays a few ms (most rows are published by a healthy relay).
5. **Writers do not notice the relay.** PUT p99 stays a few ms through the dead window, every PUT gets 200, k6 drops nothing: the admin-api only writes to Postgres.
6. **Nothing is lost in any of the 24 trials**: `lost` = 0 and `version_gaps` = 0 everywhere.
7. **single mode with two relays: 0 order violations, relay B publishes 0 rows, 0 claims lost, 0 duplicates.**
8. **multi mode: order violations above 0, almost all in the backlog phase.** The 1,000-row backlog is 10 batches of 100; each batch holds about 100 / 10 = 10 changes of every tenant. When the two relays send neighbouring batches at the same moment and the newer batch reaches a partition first, the older batch's changes of every tenant on that partition come after newer ones: up to about 10 violations per tenant per lost race, about 100 per race. About 5 pairs of batches race; if the newer one wins about 30 to 50 % of the time, that is about 5 x 100 x 0.4 = 200 violations. I am unsure of this number; I expect it between 50 and 500, with a reorder depth of about 10 (up to 20). In the steady phase I expect 0 (or a handful): one tenant's changes are 200 ms apart and a cycle takes about 10 ms, so two relays almost never hold the same tenant at the same moment.
9. **multi mode: 0 duplicates, but `retried` well above 0.** Both relays wake on every NOTIFY. The second one can claim a row the first has claimed but not locked yet (attempts becomes 2), then fails to lock it (`claim_lost`). So `retried` and `ep_outbox_relay_claim_lost_total` are in the hundreds while the consumer sees no duplicate: the upper bound is far from the truth here.
10. **multi mode does not drain the backlog visibly faster at this size.** One relay should publish 1,000 rows in about 10 cycles x 30 to 40 ms = 0.3 to 0.4 s; two relays in about half. Both are small next to the 1 to 1.5 s it takes a relay to start, so `catchup_s` is about 1.5 to 2 s in both modes. What multi mode buys is not visible here; what it costs (violations) is.
11. **Every consumer ends on the right config.** With `applyIfNewer`, the final version per tenant is the highest one; no gap means a consumer that applies by version ends on the last change in both modes.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | admin-api (`node --env-file=.env dist/main.js`, :8020, cpus 0,6) and outbox-relay processes (:8021 cpu 1, :8022 cpu 7), all started by `run.sh` per trial. Relay settings: batch 100, LISTEN on, poll 200 ms, standby poll 1 s, gauges every 500 ms, own lock key and topic filter |
| Sysctls           | none changed |
| Route / generator | `PUT /v1/admin/tenants/:id/config`, k6 `constant-arrival-rate` 50/s for 60 s over 10 fresh tenants, through the shared `runner.sh`, cpus 4,10 |
| Consumer          | `order-check.py`: a Kafka console consumer (inside a broker) piped into a Python checker on cpus 5,11; it counts duplicates and order violations from the `event_id` / `version` headers and the tenant key |
| Faults            | the relay's own fault injector: `relay:before-publish`, `relay:after-publish-before-mark`, `relay:after-mark-before-commit` (SIGKILL), armed at 20 s (steady) or on the first batch of a relay started at 20 s after a 1,000-row backlog |
| Kafka             | 3 brokers (cpus 2,8,3,9), one topic per trial, 6 partitions, RF 3, `min.insync.replicas=2`; idempotent producer, `acks=all` |
| Matrix            | part 1: 3 crash points x 2 moments x 3 repeats = 18 trials; part 2: RELAY_MODE single / multi x 3 repeats = 6 trials (two relays started at 20 s). Order flipped every other repeat. About 42 min |
| Dashboard         | [C8 - Outbox failure modes](../../../../infra/observability/dashboards/stage-3/C8%20-%20Outbox%20failure%20modes.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Part 1, one trial per cell and repeat: fresh topic and tenants, start the checker, the admin-api and a watcher relay that only reports the backlog; steady cells also start relay A. Start the stream. At 20 s arm relay A (steady) or start it armed for its first batch (backlog). When it dies: record Postgres (published, unpublished, claimed rows) and the topic's record count. 10 s later start a new relay. When the stream ends, wait until every row is published and the checker has read every record, then read Postgres (rows, attempts, delays), the topic and the checker.
2. Part 2, one trial per mode and repeat: fresh topic and tenants, checker, admin-api, the stream; at 20 s start relays A and B together in that mode. Same end as part 1, plus which relay published what and which violations belong to the backlog (outbox id up to the last row committed before the relays started).
3. Headline numbers: per cell the median and range over 3 repeats of `duplicates`, `batch_at_crash`, `retried`, `delay_max_s` (part 1) and of `violations`, `violations_backlog`, `violations_steady`, `retried`, `claim_lost` (part 2). `lost` and `version_gaps` are reported for every trial.
4. A trial is discarded (and re-run if needed) when, decided now: its status is not `ok` (k6 failed, no crash, died without the fault line, the new relay did not start, rows left unpublished, the checker did not catch up); k6 dropped iterations > 0; any PUT was not 200; `ep_outbox_relay_cycle_failures_total` increased (Kafka or Postgres failed, so the trial measured something else); k6 CPU above 70 %.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
