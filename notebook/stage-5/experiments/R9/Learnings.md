# R9 Learnings: alert state machines, idempotent transitions and flapping

The rule engine turns a stream of per-minute aggregates ("how many `order.failed` this minute") into alerts. Two
things can go wrong that have nothing to do with the rule being right or wrong:

1. **Duplicates.** Kafka delivers at least once. A restart re-reads messages after the last saved offset, and a
   replay re-reads everything. If the engine reacted to each message it read, it would send the same alert twice.
   The defense is to make the *transition* the thing that is unique: "rule R, episode A, went FIRING" can be written
   once, however many times the input is read.
2. **Flapping.** A value that wobbles around the threshold (99, 102, 98, 101) breaches and clears every other minute.
   A naive rule sends FIRING, RESOLVED, FIRING, RESOLVED... Each one is technically correct, and all of them are
   useless together. The defenses change the rule, not the plumbing:
   - **hysteresis**: clear at a lower value than the one you fire at;
   - **for_windows**: fire only after N breaching windows in a row;
   - **cooldown**: no new FIRING for a while after RESOLVED.

How EventPulse evaluates one rule (`packages/rules/src/state-machine.ts`):

1. Windows are fed in ascending order, every window, empty ones included. A window at or before the last one applied
   is a duplicate: ignored.
2. `OK → PENDING` on the first breach. After `for_windows` breaches in a row (and out of cooldown): `→ FIRING`. A
   clear window before that: `→ PENDING_CANCELLED`.
3. `FIRING → RESOLVED` after `clear_windows` clear windows in a row. Values between `clear_value` and the threshold
   (the hysteresis band) keep it FIRING.
4. Each episode has an id (`rule_id:window_start` of its PENDING). `(rule_id, alert_id, transition)` is the action's
   idempotency key.
5. The transition, the new state, the action row and its outbox row are written in **one transaction**. The consumer
   offsets are saved after it.

See also: [R10](../R10/Learnings.md) (what happens to the actions after this: webhook delivery), [ADR 0018](../../../../docs/adr/0018-rule-evaluation-and-idempotency.md)
(action idempotency), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### At-least-once input, exactly-once effect

The engine cannot stop Kafka from redelivering. What it can do is make the effect of a message idempotent: applying it
twice leaves the same result as applying it once. Here that works on two levels:
- **The state machine**: a window it has already passed is ignored.
- **The database**: a unique idempotency key on actions, so a second insert of the same action cannot happen.

### Where a crash can land

The four crash points cut the processing of a batch at different places:

| Crash point | What is done when it dies | After a restart |
| --- | --- | --- |
| after evaluation, before the transaction | the transitions exist only in memory | lost; redone from the old offsets and state |
| inside the transaction, before commit | the rows are written but not committed | rolled back; redone |
| after commit, before saving offsets | rows committed, offsets old | the windows are read again; the stored state says they were already applied, so they are skipped |
| after saving offsets | everything done | continue |

The third one is the dangerous one for duplicates, and it is exactly what the "window already seen" rule handles.

### Golden run

The state machine is pure (no clock, no I/O), so for a given input the right output can be computed offline, window by
window. The experiment compares what the engine wrote with that golden list. "Equal" means: no duplicates, nothing
missing, nothing out of order.

### Flapping, in numbers

For a value that is above the threshold with probability p in each window (independently), a bare rule (for 1, clear
1) fires once per run of breaching windows: about n × p × (1 − p) times in n windows. That is 15 in 60 windows at
p ≈ 0.5. Each FIRING comes with a RESOLVED, so about 30 notifications per hour for a value that never really changed.

### Hysteresis

Two thresholds: fire above 100, but resolve only at or below 90. A value wobbling between 95 and 105 then fires once
and stays FIRING. A real drop is needed to resolve it.

### for_windows / clear_windows

They require persistence: N consecutive windows to fire, M to resolve. For independent windows the chance of N
breaches in a row is p^N, so `for_windows` 2 roughly halves the firings at p ≈ 0.5. The cost is detection delay: a
real incident is reported N − 1 windows later.

### Cooldown

After RESOLVED, no new FIRING for a while (in event time). It caps how often one rule can notify, whatever the data
does.

## Signals and what they mean

- **Transitions by type**: what the state machine decided. On a replay there should be none.
- **Actions written**: one per FIRING and RESOLVED. Their count is what a human would receive.
- **Golden match**: the engine wrote exactly what the pure state machine computes. This is the correctness verdict.
- **Duplicate action keys**: actions with the same idempotency key. They must be 0. The unique key makes more
  impossible, so the check is really that nothing got through by another path.
- **Suppressed (duplicate)**: windows the engine read again and ignored. This is the proof that the replay happened
  and was absorbed.
- **Suppressed (cooldown)**: FIRINGs held back by the cooldown.
- **Committed at crash**: how far the first engine got before it died. Together with the final count, it shows that
  the restart finished the job without redoing the committed part.
- **Actions published**: what the outbox relay put on the actions topic. It should equal the action rows (the relay
  publishes each row once).

## Pitfalls

- **Event time, not wall time.** 60 windows of event time are processed in a few seconds. Cooldowns and windows are
  counted in event time, so the experiment does not need to wait an hour.
- **Probes move the watermark.** A window closes only when every partition's watermark has passed its end. Partitions
  without data need probe records, or the last windows never close.
- **The action rate limit is turned off.** Otherwise a flapping rule's actions would be suppressed by the per-tenant
  rate, and the action count would measure the limiter, not the state machine.
- **One engine at a time.** Two engines on the same lock would make one a standby. Two on different locks would both
  evaluate, which is a different experiment (leader election).
- **Delivery is not measured here.** "Published to actions.pending" is where the rule engine's responsibility ends.
  The notifier's own idempotency (the same key at the webhook) is R10's subject.
