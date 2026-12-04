# ADR 0018: Rules evaluate closed windows in event time with a pure per-rule state machine; actions are keyed by (rule_id, alert_id, transition)

- **Status:** Accepted for the model, the state machine (step 8a) and the engine (8b: state in Postgres, one
  transaction per tick, offsets up to the low water). The notifier's use of the key (9a) completes it.
- **Date:** 2026-12-04
- **Author:** Goutam Dogri
- **Stage:** 5, requirement S5-F7
- **Affects:** `packages/rules` (`metric.ts`, `condition.ts`, `state-machine.ts`), `services/rule-engine` (8b), the
  notifier (9a), [rule engine design](../rule-engine.md)

## Context

Alert rules must fire and resolve on the aggregates the processor already computes (`aggregates.out`). That stream
can be replayed, can carry late updates of a window, and is consumed by an engine that restarts. The same input must
never produce two notifications for one alert, flapping values must not page anybody every minute, and a replay of
last week must not alert *now*.

## Options

1. **Evaluate on every aggregate record** as it arrives (early, final, late updates). This is lowest latency, but
   one window can breach and clear several times as its count grows, so it flaps by construction.
2. **Evaluate closed windows only**, in window order, with a state machine per rule: duration (`for_windows`),
   hysteresis (`clear_value`), cooldown. Timing comes from the windows themselves (event time).
3. **Evaluate on a wall-clock schedule** (every minute, query the latest windows). This is simple, but a replay or a
   lagging processor alerts on the wrong windows, and cooldown depends on when the engine happened to run.

## Decision

1. **Closed windows only, ascending `window_start`, every window.** The engine (8b) evaluates a window once it is
   final and feeds missing windows as empty ones. A window at or before the last one applied is ignored. Late
   updates of an already evaluated window do not re-evaluate it (8b records them).
2. **A pure state machine per rule** (`step(state, rule, window)`) with OK → PENDING → FIRING → RESOLVED, `for_windows`,
   `clear_windows`, hysteresis and cooldown. Pure means: no clock, no I/O, fully table-tested and property-tested,
   and the engine's persisted state is exactly `AlertState`.
3. **Event time everywhere.** Cooldown runs on `window_end`. A replay produces the transitions the live run produced,
   at the same event times.
4. **Episode identity is deterministic:** `alert_id = rule_id:window_start` of the first breaching window. The
   action's idempotency key is **`(rule_id, alert_id, transition)`**. Re-running the same windows (a replay, a
   restart from older state, two instances during a rebalance) yields the same keys, and the notifier delivers
   each at most once (9a).
5. **Null means "don't know", not "zero".** A null value (avg of a window with no numeric values, a rate against
   prev 0 or null) neither breaches nor clears, and the state is held. Absence is the explicit `absent` op on the
   count, which is 0 for an empty window.
6. **Rate-of-change values are magnitudes in percent:** `_gt` fires when the value rose by more than `value` %,
   `_lt` when it fell by more than `value` %. `clear_value <= value` for both. This corrects the step 1 parser,
   which required `clear_value >= value` for `_lt` and so made hysteresis impossible for falling series.

## Consequences

- Alerts lag by one window plus the processor's lateness allowance: a `1m` rule with `for_windows 2` fires about
  2-3 min after the problem starts. Duration is the price of not flapping (the flapping test: 100 actions without
  hysteresis vs none with `for_windows 2`, `clear_value 0.8 × value`).
- Corrections to a window after it was evaluated (late events) do not change past decisions. They are visible in the
  data, not in the alert history.
- Disabling a FIRING rule resolves it (`reason: rule_disabled`), so no alert stays open forever.
- The engine must store `AlertState` per rule durably and atomically with its input offsets (8b); otherwise a
  restart could re-emit transitions. The idempotency key makes that harmless for notifications, but not for
  the history table.
