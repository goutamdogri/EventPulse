# Rule engine (Stage 5, S5-F7)

A tenant's alert rules are evaluated against the closed windows the processor emits on `aggregates.out`. A
rule fires a webhook when a condition holds for a number of consecutive windows, and resolves it when the condition
has cleared. Step 8a builds the pure core in `packages/rules`: the model, the metrics, the conditions and the state
machine. Step 8b builds the service that feeds it (`services/rule-engine`), and step 9a the actions and their
idempotency. Decision: [ADR 0018](adr/0018-rule-evaluation-and-idempotency.md).

## Rule model

`parseRule` (`packages/rules/src/model.ts`) validates and normalizes a rule body. admin-api calls it on every
write, and the engine reads the stored normalized definition back. The body is documented as JSON Schema in
[`schemas/rules/rule.schema.json`](../schemas/rules/rule.schema.json), which a test keeps in step with the parser.

```json
{
  "name": "orders failing", "metric": "count", "event_type": "order.failed", "window": "1m",
  "condition": { "op": ">", "value": 100, "clear_value": 80 },
  "for_windows": 2, "clear_windows": 1, "cooldown_s": 300,
  "action": { "type": "webhook", "endpoint_id": "e_..." }, "severity": "warning"
}
```

| Field | Meaning | Rules (400 otherwise) |
| --- | --- | --- |
| `metric` | `count` `sum` `min` `max` `avg` of the tenant window | `absent` needs `count` |
| `window` | a window spec the processor emits: `1m` `1h` `5m_s1m` | |
| `condition.op` | `>` `>=` `<` `<=`; `rate_of_change_pct_gt` / `_lt` (rose / fell by more than `value` %); `absent` | rate `value` > 0 |
| `condition.clear_value` | hysteresis: where a FIRING alert counts as clear (default `value`: none) | on the safe side: `<= value` for `>` `>=` and both rate ops (magnitudes), `>= value` for `<` `<=` |
| `for_windows` / `clear_windows` | consecutive breaching / clear windows needed | 1..60, default 1 |
| `cooldown_s` | after RESOLVED, no new FIRING before `window_end + cooldown_s` (event time) | 0..86 400, default 0 |

Unknown fields are errors at every level: a typo must not become a rule that silently never fires.

## From aggregates to a value

The processor emits one sub-aggregate per (tenant, type, window spec, window_start, source partition). A **tenant
window** is their sum over source partitions (`combine`):

| metric | value | empty window |
| --- | --- | --- |
| count | Σ `cnt` | 0 |
| sum | Σ `sum_value` | 0 |
| min / max | min / max of `min_value` / `max_value` | null |
| avg | Σ `sum_value` / Σ `value_cnt` (null if `value_cnt` = 0) | null |

A window with no aggregate at all is the **empty window**: count 0, sum 0, the others null. This is what makes
absence rules work.

## Conditions

| op | breached | cleared (`cv` = clear_value) |
| --- | --- | --- |
| `>` v | x > v | x <= cv |
| `>=` v | x >= v | x < cv |
| `<` v | x < v | x >= cv |
| `<=` v | x <= v | x > cv |
| `rate_of_change_pct_gt` v | pct > v | pct <= cv |
| `rate_of_change_pct_lt` v | pct < −v | pct >= −cv |
| `absent` | count = 0 | count > 0 |

`pct = (x − prev) / |prev| × 100`, where `prev` is the previous window's value. When `prev` is 0 or null the
change is undefined: neither breached nor cleared. A **null value** (min, max or avg of a window without numeric
values) is likewise neither, and the state is held. Between `clear_value` and `value` is the **hysteresis band**:
a FIRING alert stays FIRING there.

## State machine

```mermaid
stateDiagram-v2
    [*] --> OK
    OK --> PENDING: breached (alert_id = rule_id:window_start)
    RESOLVED --> PENDING: breached
    PENDING --> PENDING: breached, streak < for_windows, or in cooldown (suppressed_cooldown)
    PENDING --> FIRING: breached x for_windows and window_end >= cooldownUntil  [action]
    PENDING --> OK: not breached (PENDING_CANCELLED)
    FIRING --> FIRING: breached, or in the hysteresis band (clearStreak = 0)
    FIRING --> RESOLVED: cleared x clear_windows; cooldownUntil = window_end + cooldown_s  [action]
    FIRING --> RESOLVED: rule disabled / deleted (reason rule_disabled)  [action]
```

- `step(state, rule, window)` is pure and takes **every window in ascending `window_start`**. A window at or before
  the last one applied is a replay or duplicate: it is ignored and counted `suppressed_duplicate`.
- **Gaps:** the caller (8b) feeds missing windows as empty windows. Streaks count consecutive *windows*, not
  consecutive aggregates. A tenant that stops sending therefore breaks a `>` streak, and builds an `absent` one.
- `for_windows = 1` goes OK → FIRING in one step, and still records the PENDING transition for history.
- **Time is event time.** Cooldown is measured on `window_end`, never on the wall clock, so a replay of last
  week's windows behaves exactly like the live run did.
- **Transitions** carry `{rule_id, alert_id, transition, seq, window_start, window_end, value, threshold, action}`.
  `seq` counts the transitions of one episode: PENDING 1, FIRING 2, RESOLVED 3. Only FIRING and RESOLVED are
  actions; PENDING and PENDING_CANCELLED are history.

### Idempotency key (completed in 9a)

An alert episode is identified by `alert_id = rule_id:window_start` of its first breaching window. The same windows
always produce the same episode and the same transitions. So **`(rule_id, alert_id, transition)`** names an action
exactly once: a replay of `aggregates.out`, a restarted engine or a second engine instance produces the same key,
and the notifier (9a) delivers each key at most once. `seq` orders the transitions within an episode.

## Tests

`packages/rules`:
- every row of the transition table;
- `for_windows` 1 / 2 / 5, the hysteresis band, cooldown suppression and expiry;
- rate of change with prev 0 / null, absence, null values held, replayed windows ignored, disable.

Properties (fast-check):
- feeding a sequence a second time as a replay changes nothing;
- FIRING and RESOLVED strictly alternate, and no FIRING falls inside a cooldown;
- splitting a sequence anywhere gives the same transitions as running it whole.

Flapping (±1 around the threshold for 100 windows):
- `for_windows 1`, no hysteresis: 100 actions;
- `for_windows 2`, `clear_value = 0.8 × value`: none.
