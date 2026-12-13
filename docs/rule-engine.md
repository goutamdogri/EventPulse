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

## The engine (`services/rule-engine`, step 8b)

```
aggregates.out (every partition) ──► Assembler ──► tick ──► Postgres: alert_transitions + alerts (one tx)
   offsets from rule_engine_offsets     │            │        │
                                       EvalWatermark │        └─► retire closed windows, save offsets up to the low water
config.changed (kind=rule) ──────────► reload rule ──┘            └─► Redis mirror alert:{tenant}:{rule_id}
```

- **One active engine (Stage 5; replaced in Stage 7 step 6c).** A tenant window was spread over several
  `aggregates.out` partitions (`src_partition` is in the key), so one process had to see all of them: a leader on
  `pg_try_advisory_lock(hashtext('rule-engine'))`. Since step 6c the processor puts all of a tenant's records on one
  partition and every engine instance owns partitions, with per-partition fencing:
  [ADR 0032](adr/0032-partition-parallel-rule-engine.md).
- **Assembly.** `(tenant, type, window, window_start)` → the latest version of each `src_partition`'s
  sub-aggregate. A record for a window already evaluated is a **late update**: counted
  (`ep_rule_late_updates_total`) and never re-evaluated. The number of open windows is bounded
  (`RULE_MAX_OPEN_WINDOWS`); new windows beyond the bound are dropped and counted (`records{outcome=full}`).
- **Evaluation watermark** = the minimum over partitions of the latest `watermark_ms` seen on each, and it never
  goes back.
  - A partition that has not delivered yet holds it, unless it was empty at assignment.
  - A partition silent for `RULE_IDLE_PARTITION_MS` is ignored.
  - A window is **closed** at `window_end + RULE_EVAL_GRACE_MS (5 s) <= watermark`.
  - When tenants are quiet, the freshness prober's tenant `__probe` keeps the watermark moving. Absence rules
    depend on it: with no traffic at all, nothing closes.
- **Driven per rule, not per aggregate.** Every tick, each rule walks every window from its cursor (last evaluated
  `window_start`) up to the latest closed one, using the assembled totals or the empty window. That is how gaps
  count and how an absence rule fires for a tenant that sent nothing.
  - A rule without a cursor starts at the earliest assembled closed window of its series, or at the latest closed
    one.
  - At most `RULE_MAX_GAP_WINDOWS` (1 440) windows per rule per tick; the rest are counted as skipped.
- **State.** `alerts` (Postgres) is authoritative. A row is written only once a rule leaves "OK, never breached",
  then whenever any field changes, its cursor included. Every write is optimistic on the row as last persisted;
  a conflict reloads the states, and the next tick redoes the work. The transitions and the rows of one tick are
  one transaction. Memory adopts a tick only after it commits.
- **Offsets** are saved in `rule_engine_offsets` up to the **low water**: the smallest offset any open window still
  needs, per partition. After a crash the engine re-reads exactly the windows it has not evaluated. Windows at or
  before a rule's cursor are skipped and counted as duplicates (`ep_rule_suppressed_total{reason=duplicate}`).
- **Rule reload.** All enabled rules are loaded at start and again once the `config.changed` consumer is assigned
  (closing the race with changes made meanwhile). `config.changed` events of kind `rule` then reload that rule
  (version guard), and every rule is reloaded every `RULE_FULL_RELOAD_MS` (5 min) as the safety net:
  - disabled or deleted while FIRING → RESOLVED, `reason=rule_disabled`;
  - window, metric or event type changed → RESOLVED, `reason=rule_changed`, and evaluation starts over;
  - threshold changed → the state is kept, and the new values apply from the next window.
- **Reading alerts:** `GET /v1/admin/tenants/:t/alerts[?state=]` (admin-api) returns every rule with its current
  state, from the engine's Redis mirror `alert:{tenant}:{rule_id}`, falling back per rule to Postgres `alerts`. It
  never writes the mirror: only the engine does, after each commit, when it starts and every
  `RULE_MIRROR_REFRESH_MS` (60 s, in its serial queue, so the copy is always the latest committed state). A key
  that went missing is back within one refresh. A copy written from a
  Postgres read could overwrite a newer state. `GET .../alerts/history` lists `alert_transitions`, newest first.
- **Failover time:** after a crash a standby takes the lock at once (the session lock dies with the connection), but its consumer joins only when the dead member's Kafka session expires: about 30 s in the crash matrix (recovery 31.6 s at every point).
- **Crash points:** `rule-engine:after-eval-before-tx`, `after-tx-before-offset`, `after-offset` (crash matrix).
- **Metrics** (`ep_rule_`): `evaluations_total{outcome}`, `evaluation_lag_seconds{basis=window_end|watermark}` (from the window end: processor + grace included; from the moment the watermark closed it: the engine alone),
  `transitions_total{type}`, `suppressed_total{reason}`, `late_updates_total`, `records_total{outcome}`,
  `open_windows`, `rules_loaded`, `eval_watermark_ms`, `reloads_total{source}`, `ticks_total{trigger}`,
  `gap_skipped_windows_total`, `engine_assigned_partitions`, `engine_fenced_writes_total` (Stage 7; `engine_is_leader`
  was removed at its close-out). `/debug/stats` shows the partitions owned (`assigned`), open windows, watermark per
  partition, positions and saved offsets, and the rules with their state.

## Actions through the outbox (step 9a, S5-F8)

FIRING and RESOLVED transitions become **actions** for the notifier. They are written in the **same transaction** as
the transition and the alert state, never by a separate publish:

```
BEGIN
  INSERT alert_transitions ... ON CONFLICT DO NOTHING          -- a replayed transition: no row, so no action
  UPDATE / INSERT alerts (optimistic)
  INSERT actions (idempotency_key = rule_id:alert_id:transition) ON CONFLICT DO NOTHING
  if inserted and pending: outbox -> actions.pending, key = endpoint_id   (Avro actions.pending-value)
  -- crash point rule-engine:after-tx-before-commit
COMMIT
```

- **One logical action per transition:** a replayed or regenerated transition finds its key taken and writes nothing.
  At any crash point, the actions present are exactly those of the committed transitions (tested at all four
  points).
- **`actions.pending`** is keyed by `endpoint_id` (per-endpoint order), 6 partitions. The outbox relay publishes it
  like `config.changed`. The schema is `schemas/actions/v1.avsc`.
- **Alert storms:** each action first takes a token from the tenant's action bucket `act:{tenant}` (rate =
  `tenant_limits.action_rate_per_min` / 60 per second, burst = one minute of it).
  - **Over the rate:** the action row is still written, with `status = suppressed`; it is never enqueued and never
    silently lost. It is counted in `ep_rule_actions_suppressed_total{tenant,reason=rate}`.
  - **Storm summary:** **one** per tenant per (event-time) minute is enqueued instead: `kind = storm`,
    `transition = STORM`, key `storm:<tenant>:<minute>`, carrying the number suppressed when it was written.
  - **Failure policy:** the limiter fails **open** (`docs/failure-policy.md`).
- Metrics: `ep_rule_actions_total{status=pending|suppressed|storm}`, `ep_rule_actions_suppressed_total`.

### Delivery semantics

- **At least once, one effective delivery per key.** The notifier ([notifier](notifier.md)) can deliver an action
  more than once: after a crash between the 2xx and its mark, or after a DLQ replay of a key delivered meanwhile.
  Every delivery carries `Idempotency-Key: rule_id:alert_id:transition`, which never changes across attempts,
  tiers, replays or engine restarts. A receiver that dedups by it applies each action once.
- **Order is per endpoint, until a retry.** `actions.pending` is keyed by endpoint, so one endpoint's actions are
  first tried in order. A failed one waits on a retry tier while later ones go ahead, and so does a deferred one
  (breaker open, cap full). So a RESOLVED can arrive before the FIRING of the same episode. The payload carries
  `alert_id` and `seq` (FIRING 2, RESOLVED 3): **receivers order by `seq` within an `alert_id`** and ignore a
  transition older than one they have.
- **Nothing is dropped silently.** An action that cannot be delivered ends in `actions.dlq` (`actions.status = dlq`)
  with its class, code and attempts. An action over the tenant's rate is recorded as `suppressed` and summarized by a
  storm action.

### Idempotency key (completed in 9a)

An alert episode is identified by `alert_id = rule_id:window_start` of its first breaching window. The same windows
always produce the same episode and the same transitions. So **`(rule_id, alert_id, transition)`** names an action
exactly once: a replay of `aggregates.out`, a restarted engine or a second engine instance produces the same key,
and since 9a there is exactly one `actions` row per key (unique); the notifier (9b) delivers each action and
records the delivery against it. `seq` orders the transitions within an episode.

## alerts.changed (Stage 9, S9-F7) {#alerts-changed-stage-9}

The dashboard's live alerts (the realtime gateway's `alerts` channel, [realtime-protocol.md](realtime-protocol.md))
come from the compacted topic `alerts.changed`, written through the same shard outbox and in the **same
transaction** as the transitions:

```
BEGIN
  INSERT alert_transitions ... ON CONFLICT DO NOTHING
  ... alerts, actions (above)
  for each transition INSERTED: outbox -> alerts.changed, key = tenant|rule_id   (Avro alerts.changed-value, schemas/alerts/v1.avsc)
  for each rule deleted since its last batch: outbox -> alerts.changed, key = tenant|rule_id, payload NULL (tombstone)
COMMIT
```

- **One record per committed transition.** A replayed transition inserts no row, so it writes no record; a crash
  before the commit leaves neither (crash matrix `rule-engine` checks the outbox rows equal the transitions at every
  point). Order per rule follows the commit order (one rule is evaluated by one engine, key = `tenant|rule_id`).
- **Record:** `tenant_id, rule_id, rule_name, rule_version, alert_id, seq, transition, state` (the state after it;
  PENDING_CANCELLED leaves `OK`)`, window_start, window_end, value, threshold, reason, severity, occurred_at`. Headers
  `kind: alert_changed, transition, rule_id, alert_id, seq`.
- **Tombstones.** Deleting a rule writes a tombstone in admin-api's delete transaction, and the engine writes one more
  after the rule's final transition (`rule_disabled` RESOLVED, it reacts to config.changed later), so a deleted rule
  leaves the compacted topic for good. The outbox payload column is nullable since shard migration 0007; the relay
  publishes a NULL payload as a Kafka tombstone.
- **Settings:** `RULE_ALERTS_TOPIC` (default `alerts.changed`; `off` writes nothing). Tests point it at a lane topic
  of their own.
- **Topic:** 6 partitions, RF 3, `min.insync.replicas` 2, `cleanup.policy=compact`, created by kafka-init. The
  gateway reads it from the beginning at every start: the latest transition of every live rule.

## Tests

`tests/rules` (`make rules-e2e`) runs a scripted `aggregates.out` stream: 12 one-minute windows with two source
partitions and early + final versions, `__probe` records on every partition, and two rules. It checks:
- the golden: the transitions written equal the state machine run window by window, and a late update is counted
  and not re-evaluated;
- replay: offsets reset → zero new rows, duplicates counted;
- a restart after a crash at each of the three crash points equals the uninterrupted run;
- disabling the FIRING absence rule through the admin API gives exactly one RESOLVED (`rule_disabled`).

The same stream is the crash matrix's `rule-engine` scenario.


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
