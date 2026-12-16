# R10 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The notifier claims that one tenant's broken webhook endpoint cannot delay other tenants' alerts, because of timeouts,
per-endpoint and per-tenant caps, and a breaker per endpoint. The e2e suite checks one case (hang, protected) as
pass/fail. R10 measures every failure mode with the protections on and off. It answers:
- how much each protection is worth: healthy latency, retry volume, DLQ size;
- how long recovery takes after the endpoint is fixed;
- whether replaying the DLQ delivers each action exactly once.

That tells me which defaults matter most, and what an endpoint outage really costs.

## Hypothesis

A slow or hung endpoint exhausts the notifier's workers and delays other tenants' notifications unless timeouts,
breakers and per-endpoint caps exist. With them, healthy tenants keep their baseline latency. The breaker also cuts the
retries sent to a dead endpoint, and with them the DLQ. A replay delivers the dead letters once each.

## Predictions (written before the run)

Per cell the bad tenant sends 20/s × 20 s = **400** actions. The healthy tenants send 15/s × 45 s = **675**. There are
32 workers. Retry delays are 1 / 3 / 6 s with full jitter (mean 0.5 + 1.5 + 3 = 5 s to use up all 4 attempts). The
breaker opens after 5 failures in a row and half-opens after 3, 6 and 12 s.

1. **Healthy delivery is complete** in every cell: `h_delivered` = `h_sent`.
2. **Healthy latency** (`h_fault_p99_ms` vs `h_base_p99_ms`):
   - **protected**, every mode: within 2× baseline, or baseline + 150 ms (the e2e test's bound). The bad endpoint
     holds at most 2 workers (`b_max_inflight` ≤ 2, `workers_busy_max` well below 32).
   - **unprotected hang**: the bad tenant would need 20 × 15 s = 300 workers, so all 32 are taken
     (`workers_busy_max` = 32). The pool frees 32 / 15 = 2.1 workers/s, shared with a flood of bad actions, so
     healthy p99 is **> 5 s**, probably near the 15 s timeout.
   - **unprotected slow:5000**: it needs 20 × 5 = 100 workers, so the pool is again saturated. Healthy p99 is
     **1-5 s**.
   - **unprotected 500 / flaky / 400**: the failures are fast (ms), so the pool never fills. Healthy p99 stays within
     2× baseline: no bulkhead is needed for fast failures.
3. **Retry volume and DLQ, status:500:**
   - unprotected:
     - actions sent more than about 5 s before the fix use up their attempts, so `b_dlq` ≈ 400 × 15/20 ≈
       **300** (260-340);
     - `b_attempts` ≈ 300 × 4 + 100 × about 2.5 ≈ **1450**;
     - `retries` ≈ **1000**.
   - protected:
     - the breaker opens after 5 attempts (well under a second);
     - probes fail at about 3 s and 9 s and succeed at about 21 s, the first after the fix;
     - `b_attempts` ≈ **10**, `breaker_opens` ≈ **3**;
     - `b_dlq` ≈ **0**, since deferrals use no attempts.

   This is the breaker's main value: about **150× fewer attempts and no DLQ**.
4. **hang / slow:5000, protected**: 2 s timeouts at a cap of 2 give the 5th consecutive failure at about 6 s, so the
   breaker opens then. Expected values:
   - `b_attempts` ≈ 10;
   - `b_dlq` ≈ 0;
   - `deferred_endpoint_cap` > 0 before the breaker opens, `deferred_breaker` large after.

   **hang unprotected**: `b_dlq` ≈ 0, because 4 × 15 s attempts cannot be used up within the 20 s fault.
5. **flaky:0.3:**
   - unprotected: `b_attempts` ≈ 400 / 0.7 ≈ **570**; `b_dlq` ≈ 400 × 0.3⁴ ≈ **3**.
   - protected: the error rate of 30 % is under 50 %. 5 failures in a row has a probability of 0.3⁵ = 0.24 % per
     attempt, so `breaker_opens` is **0-2** and the outcome is close to unprotected.
6. **status:400 (permanent)**, both variants:
   - `b_dlq` = **400**, `b_attempts` = **400**, `retries` = 0, `breaker_opens` = 0 (4xx do not count).
   - Replay: `dlq_replayed` = 400, `replay_delivered` = 400, `b_duplicates` = **0**, `replay_secs` of a few seconds.
7. **Time to recovery:**
   - `first_ok_after_fix_ms`:
     - unprotected 500 / flaky / 400: under 1 s (the next retry, or 0 since new actions stop);
     - protected 500: up to the current cooldown (about 1-12 s);
     - unprotected hang: about 15 s, since requests already hanging wait for their timeout.
   - `drained_after_fix_ms`:
     - protected: **10-35 s**, because deferred actions back off up to 30 s per deferral;
     - unprotected 500: under about 10 s, but with the DLQ left to replay.
8. **Replay is exactly once** wherever there was a DLQ: `b_effective` = `b_sent` after the replay, and
   `b_duplicates` = 0.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Notifier          | one process per cell on :8070 (the lane's notifier); NOTIFIER_WORKERS 32; retry delays 1000 / 3000 / 6000 ms; breaker 5 in a row or > 50 % (min 10), open 3 s doubling to 15 s; CAP_DEFER_MS 1000 |
| Receiver          | webhook-sim in the driver process (signatures verified) |
| Healthy tenants   | 3, endpoint max_concurrency 8, action_concurrency 16, 15 actions/s together |
| Bad tenant        | 20 actions/s during a 20 s fault; protected: cap 2, timeout 2 s, tenant cap 4, breaker on; unprotected: cap 32, timeout 15 s, tenant cap 256, breaker off |
| Sysctls           | none changed |
| Generator         | the vitest driver `tests/rules/experiments/r10.exp-spec.ts`, one long-lived Kafka producer, 200 ms ticks |
| Matrix            | 3 repeats × (5 modes × 2 protections + ok control) = 33 cells; about 45 min |
| Dashboard         | [R10 - Webhook endpoint failures](../../../../infra/observability/dashboards/stage-5/R10%20-%20Webhook%20endpoint%20failures.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Build the lane's services and migrate the test database. Check that :8070 is free and the actions schema is
   registered.
2. Create the lane, 3 healthy tenants with endpoints and limits, and the bad tenant.
3. Per cell (protection order alternated per repeat):
   1. Create fresh topics, a new bad endpoint with the variant's cap and timeout, the bad tenant's limit, and the sim
      mode. Start a new notifier and warm it up.
   2. Run 10 s baseline, 20 s fault, the fix, then 15 s recovery.
   3. Drain (≤ 60 s).
   4. If there is a DLQ, run `dlq-replay`.
   5. Write one row.
4. Headline: per mode × protection, the mean over repeats of healthy fault p99 against baseline, `b_dlq`,
   `b_attempts`, `breaker_opens`, `drained_after_fix_ms`, and replay correctness.
5. Discard criteria, decided now:
   - a cell whose healthy keys are not all delivered for a reason other than the bad tenant (`h_delivered` <
     `h_sent` in a protected or control cell means the lane misbehaved);
   - host CPU above 0.8 during the fault;
   - SSRF blocks > 0;
   - the driver aborting mid-cell.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
