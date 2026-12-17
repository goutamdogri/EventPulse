# I14 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know, for a few things that do and don't hurt users, which alert style fires and when:

- the cause rules (CPU, memory, lag, restarts, throttling, replicas);
- the SLO burn-rate alerts EventPulse pages on.

I compare that with what users actually got. Then I can say whether paging only on burn rate (docs/alerts.md) is right for this system: how much noise the cause style would add, what it would miss, and how late the burn-rate page comes for a real problem.

## Hypothesis

Alerts based on causes (CPU, queue depth) fire often without user impact; burn-rate alerts fire only when users are hurt.

The mechanism I think is behind it:

- Causes are internal states that often don't reach users, and they miss harms that don't pass through them.
- Burn-rate alerts are defined on user-facing SLIs, so they can only fire when users get bad answers, and only when enough of them do.

## Predictions (written before the run)

The thresholds, from `chaos/alert-styles/cause.yaml` and the SLO rules:

- **Cause:** CPU > 0.8 for 2 min; lag > 10 000 for 1 min; memory > 80 % of the limit for 2 min; any restart; throttling > 25 % for 2 min; replicas below desired for 1 min.
- **Latency fast-burn page:** more than 14.4 % slow over 1 h and 5 min, for 1 min.
- **Freshness fast-burn page:** the same 14.4 %.

1. **quiet: 0-1 cause alerts, no page.**
   - At 300 events/s no pod is near 0.8 CPU (ingest-api ~0.2 a pod) and lag stays far below 10 000.
   - The only candidate is CauseHighMemory, if a pod in ep-app sits above 80 % of its limit at rest.
   - No page, users fine (all bad-seconds ~0).
2. **cpu-busy: a cause alert, no harm.**
   - 4 busy loops in the processor pod put it at ~4 cores, so CauseHighCpu fires ~2-2.5 min after the fault (`cause_first_s` ≈ 120-150) and stays for ~5 min (`cause_alert_min` ≈ 4-6).
   - The host has 12 cores, so users see nothing (`user_hurt` false) and no page. A pure false alarm.
3. **lag-pause: a cause alert, a short real harm, no page.**
   - Lag passes 10 000 after ~35 s, so CauseConsumerLag fires ~1.5-2 min after the fault and stays until the backlog drains.
   - The views go stale, so freshness-bad breaks for ~5-6 min (`bad_freshness_s` ≈ 300-400, `user_hurt` true).
   - The 1 h freshness window reaches only ~6/60 ≈ 10 % < 14.4 %, so no page.
   - Here the cause style notices a real, small harm that the burn-rate style deliberately lets pass as affordable.
4. **slow-ingest: no cause alert, a late page.**
   - Every request waits ~100 ms for the broker ack, so latency-bad is ~100 % for 12 min (`bad_latency_s` ≈ 720) and p99 rises from ~10-20 ms to ~120 ms.
   - None of the causes moves: CPU, lag, memory, restarts and replicas stay normal. `cause_n` = 0.
   - ErrorBudgetFastBurn/ingest-latency fires once the 1 h window passes 14.4 % (~8.6 min) plus 1 min of `for:`: `page_first_s` ≈ 560-640 s.
   - So the users were hurt ~9-10 min before anyone was paged, and the cause style would never have paged at all.
5. **All cells:** lost = 0, no restarts, no SlowBurn. A BurnTicket for ingest-latency can appear after slow-ingest runs (6 h window > 1 %) and be carried into later runs.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, 12-core host; SLO rules from `deploy/observability/rules/slo.generated.yml` (latency 99 % < 50 ms, freshness 99 % < 5 s, availability 99.9 %), fast burn 14.4x over 1 h and 5 min (for 1 min) |
| Fault | the cause rules (`chaos/alert-styles/cause.yaml`, severity none, style cause) from 30 s; at 3 min: none, 4 busy loops in the processor pod 6 min, the processor paused 5 min, or +100 ms (jitter 10 ms) ingest-api to Kafka 12 min |
| Cells | quiet, cpu-busy, lag-pause, slow-ingest |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 20 min, fresh tenant per run |
| Steady state | ingest 5xx (1 min) <= 0.1 %, latency-bad (1 min) <= 1 %, freshness-bad (1 min) <= 1 %, no canary loss; recover_within 600 s |
| Matrix | 4 cells x 3 repeats = 12 runs, rotated, ~26 min a run, ~5 h 30 min plus settle waits |
| Dashboard | [I14 - Alert styles.json](../../../../infra/observability/dashboards/stage-7/I14%20-%20Alert%20styles.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I14/run.sh` runs the chaos runner once per (cell, repeat), after waiting until no page-level burn alert fires, the latency 5 min ratio is under 1 % and the cause rules are gone. It flattens each record into a `summary.tsv` row.
2. Every run is measured. There are no probe runs.
3. For each cell I report, over 3 repeats:
   - the cause alerts and their first time and firing minutes;
   - the pages and tickets and the first page time;
   - the bad-seconds of errors, latency and freshness, and whether users were hurt.

   From these I build one table per cell: alerts that fired with harm (true positive), alerts that fired without harm (noise), harm with no alert (miss).
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a restart in ep-* (it would fire CausePodRestarted for a reason outside the cell);
   - an injection that failed;
   - a run that started before the burn alerts cleared (skipped as REFUSED_NOT_SETTLED);
   - host CPU above ~85 % for more than a minute (except cpu-busy, where I note it).
5. A run counts against the hypothesis if:
   - a burn-rate page fires in quiet or cpu-busy (no harm);
   - slow-ingest doesn't page;
   - cause alerts fire in slow-ingest and stay quiet in cpu-busy (the opposite of the prediction).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
