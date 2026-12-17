# I10 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what each shutdown protection is worth under load:

- for ingest-api, the 8 s preStop sleep and the drain;
- for the processor, the clean leave (commit and LeaveGroup).

I measure failed requests, orphaned partitions, lag and events read twice, each next to a control that stops the same pods in the same way with the protections on. Then I can say whether step 9's settings are what keeps deploys at zero errors, and which part matters more. If removing preStop alone costs nothing, the drain and Envoy's retries are doing the work.

## Hypothesis

Without preStop and readiness handling, rolling updates produce a burst of connection errors; consumers that exit without a clean leave cause rebalance storms and duplicates.

The mechanism I think is behind it:

- **Without preStop,** SIGTERM arrives while Envoy still sends to the pod.
- **Without the drain,** the process exits with requests in flight and closes connections under them.
- **A consumer that exits without leaving** keeps its partitions for the session timeout, and its uncommitted events are read again.

## Predictions (written before the run)

The override comes at 60 s. The changed pods stop at the kills (150 s, 240 s) and at the rollback (360 s), which is 4 ingest-api pod stops (1 + 1 + 2) or 3 processor stops (1 + 1 + 1) per run. Load is 300 events/s, about 150 a pod for ingest-api, and the processor has 1 replica with 6 partitions.

1. **api-control: no failed requests.** preStop holds each pod for 8 s while Envoy learns it's gone, then the drain finishes the rest. `k6_failed` = 0 and edge 5xx = 0 in all 3 runs. The p99 bump comes only from the other pod taking all the load (~300/s on one pod, still under 50 ms).
2. **api-no-prestop: almost nothing.**
   - SIGTERM comes at once, but the drain still stops accepting, finishes in-flight requests and closes idle connections.
   - New requests Envoy sends in the few seconds before it sees the removal hit a closed listener. That's a connect failure, which is retried on the other pod.
   - A few may race a closing keep-alive connection and come back as 503.
   - I predict 0-5 failed requests a run, retries > 0, and `bad_edge_s` mostly 0.
3. **api-no-drain: a short burst each stop.**
   - The process exits ~1 ms after SIGTERM: the requests in flight (~150/s x ~5 ms ≈ 1 a pod) are cut, and every keep-alive connection Envoy holds to the pod dies.
   - Then, for the ~1-5 s until Envoy drops the endpoint, new requests are connect failures, mostly retried.
   - I predict 5-50 failed requests a run (1-15 per stop), Envoy resets with active requests > 0, and the 1 min edge check broken for ~60 s after each stop: `bad_edge_s` ≈ 120-240.
   - No loss: 202 is only sent after Kafka acknowledged the event, so a cut request was either acknowledged or failed. I'm about 75 % sure.
4. **proc-control: small lag, no orphans.**
   - Rollout: the new pod joins, the old one commits and leaves, and a rebalance hands over the partitions in a few seconds.
   - Kill: the old pod leaves at once, but the new pod needs ~10-20 s to start and restore checkpoints, so lag rises to ~3 000-6 000.
   - `unassigned_s` is ~0-15 (the sample may catch the gap between the leave and the new member) and duplicates ~0.
5. **proc-no-leave: a 30 s gap and events read twice.**
   - Each stop leaves the old member's partitions orphaned until the 30 s session timeout. Lag grows by ~300/s x ~30 s ≈ 9 000 (more than proc-control), so the processor-lag check breaks at each stop.
   - `unassigned_s` ≈ 30-45 per stop.
   - Events since the last commit are read again: `dup_est` > 0, a few hundred to a few thousand per stop, depending on the commit interval.
   - The audit still shows duplicates = 0, because the processor's and the sink's dedup catch them.
   - Rebalances a minute about the same as proc-control (2-4). No storm with one member.
6. **All cells:** lost = 0, no container restarts (a kill is a delete, not a restart), no SLO alert. The hypothesis's burst of errors shows only in api-no-drain, and its rebalance storm doesn't happen at this size; its duplicates happen inside the pipeline but not in the stored data.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, 12-core host; ingest-api 2 replicas (HPA 2-6), processor 1 replica (KEDA), 6 partitions on events.raw; rolling update maxSurge 1 / maxUnavailable 0; preStop sleep 8 s, `SHUTDOWN_DEADLINE_MS` 25 s, grace period 40 s, consumer session timeout 30 s |
| Fault | Helm values override of ingest-api or processor from 60 s for 5 min (preStop 0, `SHUTDOWN_DEADLINE_MS=1`, or an annotation for the controls), graceful pod kills at 150 s and 240 s, helm rollback at 360 s |
| Cells | api-control, api-no-prestop, api-no-drain, proc-control, proc-no-leave |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 8 min, fresh tenant per run |
| Steady state | ingest 5xx (1 min) <= 0.1 %, latency-bad (1 min) <= 1 %, edge 5xx (1 min) <= 0.1 %, processor lag <= 5 000, sink lag <= 5 000, no canary loss; recover_within 300 s |
| Matrix | 5 cells x 3 repeats = 15 runs, rotated, ~12 min a run, ~3 h |
| Dashboard | [I10 - Graceful shutdown.json](../../../../infra/observability/dashboards/stage-7/I10%20-%20Graceful%20shutdown.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I10/run.sh` runs the chaos runner once per (cell, repeat), after waiting until both releases are back on their normal settings. It flattens each record into a `summary.tsv` row.
2. Every run is measured. There are no probe runs.
3. For each cell I report the median and range over 3 repeats of:
   - k6 failed requests, peak edge and ingest 5xx, Envoy resets, connect failures and retries;
   - p99;
   - the processor's minimum partitions held, seconds with fewer than 6, rebalances, duplicates skipped, peak lag;
   - seconds each check was broken, recovery after the rollback, alerts;
   - lost and duplicates in the audit.

   Each cell is compared with its control.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a container restart anywhere in ep-*;
   - a Helm or kill failure;
   - a run that started before the previous one settled (skipped as REFUSED_NOT_SETTLED);
   - host CPU above ~70 % for more than a minute;
   - KEDA scaling the processor above 1 replica in a processor cell (I note it and look at it on its own).
5. A run counts against the hypothesis if:
   - api-no-drain fails no more requests than api-control;
   - proc-no-leave has no longer orphan gap or higher lag than proc-control;
   - or, the other way, api-control or proc-control themselves fail requests, orphan partitions or lose events. That would mean step 9's protections don't work either.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
