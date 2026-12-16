# R9 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The rule engine claims two things:
- replays and crashes never create duplicate alerts, because transitions are idempotent and written in one
  transaction;
- the rule options (hysteresis, `for_windows`, cooldown) stop a noisy value from flapping.

The e2e suite checks the first claim as pass/fail on a 12-window script. R9 measures both on a longer, deliberately
noisy stream: how many transitions and actions each rule produces on a first read, a full replay and a crash at each
crash point, compared with the pure state machine. The answer tells me whether I can rely on replays as a recovery
tool. It also tells me which rule defaults to recommend for noisy metrics, and what each defense costs in alerts and
delay.

## Hypothesis

- Replaying the stream or restarting the engine mid-evaluation creates no duplicate transitions or actions. The
  engine's output equals the state machine run once over the windows.
- A value oscillating around the threshold flaps on a bare rule: one FIRING per run of breaching windows. Hysteresis
  and `for_windows` each cut that, and together with a cooldown they reduce it to a couple of episodes per hour.

## Predictions (written before the run)

The state machine is pure, so the rule counts below are what `packages/rules` computes for the exact series of each
seed (mulberry32(seed), count = 85 + ⌊31 × rand⌋, 60 windows). These are model predictions. The experiment checks
whether the engine, with Kafka, Postgres, the outbox and crashes, writes exactly them.

1. **flap, transitions per rule** (P = PENDING, C = PENDING_CANCELLED, F = FIRING, R = RESOLVED):

   | Seed | bare | hyst | for2 | full |
   | --- | --- | --- | --- | --- |
   | 1 | P14 F14 R13 | P7 F7 R6 | P8 C2 F6 R5 | P6 C4 F2 R1 |
   | 2 | P19 F19 R18 | P12 F12 R11 | P9 C5 F4 R3 | P6 C4 F2 R1 |
   | 3 | P16 F16 R15 | P8 F8 R7 | P9 C5 F4 R3 | P7 C5 F2 R1 |

   - **Actions** (F + R): bare 27 / 37 / 31; hyst 13 / 23 / 15; for2 11 / 7 / 7; full 3 / 3 / 3.
   - **All rules together:** 95 / 125 / 106 transitions, 54 / 70 / 56 actions.
   - **Reductions** against bare: hysteresis halves the actions (about 0.5×), `for_windows` 2 cuts them to about
     0.25×, and all three together to about 0.1×.
   - **`match` = true** for every rule and seed.
2. **flap, the rough rule behind it**: bare FIRINGs ≈ n × p × (1 − p) with p = P(count > 100) = 15/31 ≈ 0.48, so
   60 × 0.25 ≈ 15 (observed in the model: 14-19).
3. **replay**:
   - **0** new transitions and **0** new actions; `published` delta 0.
   - `suppressed_dup` ≈ 4 rules × 60 windows = **240**, give or take the windows a batch boundary splits.
4. **crash at each of the 4 points**:
   - After the restart, `match` = true, `actions` = the golden action count, and `dup_action_keys` = **0**.
   - `published` = the golden action count: the outbox rows of a rolled-back transaction never existed, so nothing is
     published twice.
   - `committed_at_crash`:
     - `after-eval-before-tx` and `after-tx-before-commit`: less than the total (the dying batch is not committed);
     - `after-tx-before-offset` and `after-offset`: also less than the total, because the crash is at the 2nd batch
       with transitions.
5. **What I expect NOT to change**: gap-skipped windows 0, evaluation conflicts 0, actions suppressed 0 (rate limit
   off).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Engine            | rule-engine spawned by the driver on :8061, on a throw-away lane (tenant, admin-api, outbox-relay, aggregates / actions / config topics) on the TEST database; grace 0, tick 200 ms, batch 4, idle partition 3 s (lane defaults), `ACTION_RATE_LIMIT_ENABLED=false` |
| Stream            | 60 one-minute windows of event time; count of `r9.flap` uniform 85..115 (seeded), two source-partition finals per window, a probe per partition |
| Rules             | bare (> 100, for 1, clear 1), hyst (> 100, clear_value 90), for2 (> 100, for 2, clear 2), full (> 100, clear 90, for 2, clear 2, cooldown 600 s) |
| Sysctls           | none changed |
| Generator         | the vitest driver `tests/rules/experiments/r9.exp-spec.ts` (no HTTP load) |
| Matrix            | 3 seeds × (flap + replay + crash at 4 points); about 10 min |
| Dashboard         | [R9 - Rule engine duplicates](../../../../infra/observability/dashboards/stage-5/R9%20-%20Rule%20engine%20duplicates.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Build the lane's services and migrate the test database. Check that :8061 is free and the aggregates schema is
   registered.
2. Per seed:
   1. Create the lane and the four rules, compute the golden transitions, and produce the stream.
   2. **flap**: one engine to the end of the stream; record counts, actions, published, and the golden match.
   3. **replay**: delete the offsets and run a new engine to the end; record new transitions, new actions and
      duplicates suppressed.
   4. **crash**, for each point: reset the engine state, run an engine with `FAULTS=<point>@2` until it is killed,
      record the committed transitions, then run a new engine to the end; record counts, actions, duplicate keys,
      published and the match.
   5. Clean the lane up.
3. Headline: per scenario, `match` and `dup_action_keys` across the 3 seeds. For flap, the per-rule FIRING and action
   counts with each defense's ratio to bare.
4. Discard criteria, decided now:
   - a crash scenario where the engine was not killed at the point (`committed_at_crash` equal to the golden total);
   - actions suppressed > 0;
   - gap-skipped windows > 0;
   - the driver timing out before the watermark reached the end.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
