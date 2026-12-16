# R11 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

When thousands of rules of one tenant fire together, does the storm flood the notifier and Postgres and delay other
tenants' alerts? And how much does the per-tenant outbound action rate limit help, at each hop?

The e2e suite checks the limiter's arithmetic: 1 per minute gives 1 pending and the rest suppressed. R11 measures the
storm's cost along the whole outbound path at 100, 1000 and 5000 rules, with the limit on and off. It answers where a
storm piles up (engine transaction, outbox, notifier) and which of those the limit actually removes. That tells me
whether `action_rate_per_min` alone is enough, or whether the engine-side cost of a storm needs its own bound (for
example `max_rules`).

## Hypothesis

One tenant with many rules firing at once floods the notifier and Postgres unless per-tenant action rate limits apply.
With the limit, the outbox, the notifier and the other tenants are protected. The engine still writes every
transition and action row, so the write cost remains.

## Predictions (written before the run)

Per cell: N rules FIRING in w1 and RESOLVED in w2. The bucket holds 60 tokens and refills 1/s. w2 comes about 20 s
after w1.

1. **Transitions** (`storm_transitions`) = 3N in both variants: PENDING and FIRING at w1, RESOLVED at w2. That is 300,
   3000 and 15000.
2. **Actions written** = 2N in both variants. How they split:

   | Variant | `storm_enqueued` | `storm_summaries` | `storm_suppressed` |
   | --- | --- | --- | --- |
   | limit | ≈ 60 + 20 = **80** (75-90) whatever N is | **2** (one per event minute) | ≈ 2N − 80 (120 / 1920 / 9920) |
   | nolimit | **2N** (200 / 2000 / 10000) | 0 | 0 |

   `outbox_rows` = enqueued + summaries (+ 2 for the quiet tenant).
3. **Engine commit of the storm** (`engine_commit_w1_ms`): about the same in both variants, because the same rows are
   written: N=100 under 0.5 s, N=1000 about 1 s, N=5000 about **3-10 s**. limit is at most slightly faster (fewer
   outbox rows).
4. **Outbox backlog** (`outbox_max_unpublished`):
   - limit: ≤ about 65 rows, age under 0.5 s.
   - nolimit: about N rows right after the commit. The relay moves 100 rows per cycle, at an estimated 2000-5000
     rows/s, so 5000 rows take **1-3 s** (`outbox_max_age_s` about 1-3 s).
5. **Notifier queue**:
   - limit: `notifier_max_lag` and `held_max` ≤ about 65.
   - nolimit: the storm tenant can deliver 4 at a time. The rest is deferred with 1 s doubling to 30 s per deferral,
     so `held_max` ≈ N − 4 (up to the 10000 cap) and `deferred_tenant_cap` is several times N.
6. **Drain** (`drain_w1_ms`):
   - limit: a few seconds at every level (about 61 deliveries).
   - nolimit: grows with N because of deferral backoff, about **10-40 s at 1000** and **30-120 s at 5000**.
7. **Quiet tenant** (`quiet_fire_e2e_ms`; `quiet_fire_notify_ms` is its action's `created_at` to the webhook):
   - N=100: about the baseline (a few hundred ms) in both variants.
   - N=5000 limit: e2e ≈ the storm's commit (seconds, as the quiet rule shares the tick); notify stays near baseline.
   - N=5000 nolimit: e2e ≈ commit + outbox backlog + notifier backlog, so notify is **1-10 s**.

   So the limit fixes the part after the commit but not the commit itself.
8. **Postgres**: inserted rows per window ≈ 2N transitions + N actions + outbox rows (+ about N `action_log` rows in
   nolimit, as each delivery is logged). nolimit at 5000 is therefore roughly 1.3-1.5× the inserts of limit at 5000.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Path              | scripted aggregates.out → rule-engine (:8061, lane defaults: grace 0, tick 200 ms, batch 4) → actions + outbox → outbox-relay (poll 50 ms, batch 100) → actions topic → notifier (:8070, 32 workers) → webhook-sim (ok) |
| Tenants           | storm tenants with 100, 1000 and 5000 rules (count of r11.err > 10, for 1, clear 1); quiet tenant with 1 rule; all with action_rate_per_min 60, action_concurrency 4, max_rules 10000 |
| Variants          | limit (ACTION_RATE_LIMIT_ENABLED=true, bucket cleared per cell) vs nolimit (false) |
| Stream per cell   | w0 count 5, w1 count 50 (storm), w2 count 5 (resolve) ≥ 20 s later; 3 minutes of event time per cell |
| Sysctls           | none changed |
| Generator         | the vitest driver `tests/rules/experiments/r11.exp-spec.ts` |
| Matrix            | 3 repeats × 3 levels × 2 variants = 18 cells; about 30 min including rule creation |
| Dashboard         | [R11 - Alert storm](../../../../infra/observability/dashboards/stage-5/R11%20-%20Alert%20storm.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Build the services and migrate the test database. Check that :8061 and :8070 are free and both schemas are
   registered.
2. Create the lane, the tenants, endpoints, limits and the 6101 rules through the admin API. Start one notifier.
3. Per cell (variant order alternated per repeat):
   1. Clear the bucket (limit cells only) and start the engine for the storm tenant + quiet.
   2. Produce w0 and wait for it to be evaluated.
   3. Produce w1 and measure commit, quiet webhook and drain, sampling the outbox, the notifier lag and the held
      records.
   4. Produce w2 (≥ 20 s after w1) and measure the same.
   5. Count the actions by status and write the row.
4. Headline: per level × variant, the mean over repeats of `storm_enqueued`, `engine_commit_w1_ms`,
   `outbox_max_unpublished`, `drain_w1_ms` and `quiet_fire_e2e_ms` / `quiet_fire_notify_ms`.
5. Discard criteria, decided now:
   - a cell whose drain timed out (`drain_w1_ms` empty);
   - `storm_dlq` > 0;
   - evaluation conflicts > 0;
   - `rules_loaded` ≠ N + 1;
   - host CPU above 0.8 during w1.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
