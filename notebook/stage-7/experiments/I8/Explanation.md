# I8 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to see how CPU and memory limits actually fail on ingest-api under load, and whether my dashboards would show it. ADR 0029 decided that EventPulse sets no CPU limits because throttling hurts p99; I8 measures that claim. I also want to know whether a too-small memory limit ends in kernel OOM kills or in V8's own heap crash, and what users see either way. I compare two CPU limits (~70 % and ~85 % of the average use) and two heap shares under a 160 MiB limit with a control that only rolls the pods. Once I know, I can confirm or revise ADR 0029, check that the heapPercent guardrail is worth keeping, and decide whether we need a throttling or OOM alert.

## Hypothesis

A low CPU limit causes throttling and p99 spikes while average CPU looks fine; a memory limit below the Node heap setting produces OOM kills.

The mechanism I think is behind it:

- **CPU:** CFS gives a 300m container 30 ms of CPU time per 100 ms period across all its threads. Node's parallel threads (event loop, GC, libuv, librdkafka) spend that in bursts. After a burst the whole process waits for the next period, so unlucky requests wait tens of milliseconds while the average stays at ~70 %.
- **Memory:** heap + non-heap memory crosses the container limit and the kernel kills the process. The chart caps the heap at 90 % of the limit, so a heap above the limit can't be configured. heapPercent 90 under 160 MiB is the closest I can get.

## Predictions (written before the run)

The load is 300 events/s: 150 a pod, 2 pods, HPA off. The autoscaling calibration says ~1.3m CPU per event/s + 16m idle, so ~211m a pod on average. The override comes at 60 s and the rollback at 360 s. Fault values are medians from 30 s after the override until the rollback. The normal p99 at 300 events/s is ~20-30 ms (the calibration: p99 under 50 ms up to 600 events/s).

1. **control: the rollouts cost almost nothing.**
   - Two rolling restarts with maxSurge 1 / maxUnavailable 0: no 5xx and no edge errors (`bad_errors_s`, `bad_edge_s` = 0).
   - A short p99 bump while the new pods warm up (JIT, Kafka connections), maybe up to ~50-100 ms for ~15-30 s. The latency-bad check may break for one or two samples (`bad_latency_s` ≤ 30).
   - No throttling series (no CPU limit), no restarts. MTTR ~0, or one minute at most.
2. **cpu-300m: throttled while the average looks fine.**
   - Average CPU a pod ≈ 210-230m, so `cpu_of_limit` ≈ 0.7-0.8: comfortable on a dashboard.
   - The throttled share is 20-50 % of periods.
   - p50 rises by only ~2-10 ms, but p99 goes from ~25 ms to ~80-150 ms. The worst wait is the rest of a period, ~70 ms, plus queueing behind other waiting requests.
   - Event-loop lag p99 rises to ~40-80 ms.
   - The latency-bad ratio goes to ~5-15 %, so the steady state breaks (`visible_after_s` ≈ 30-90 s, by latency-bad-1m).
   - No errors: nothing comes close to the 5 s Kafka timeout or the queue bounds.
   - No alert: the latency fast burn needs > 14.4 % bad over 1 h, and 5 min of ≤ 15 % is ≤ 1.25 % of an hour.
   - Recovery after the rollback ≈ 60-90 s: the rollout plus the 1 min window.
3. **cpu-250m: the same, worse.**
   - `cpu_of_limit` ≈ 0.85-0.9 and a throttled share of 40-80 %. p99 ~150-400 ms, latency-bad ~15-40 %.
   - It still keeps up on average: (250 - 16) / 1.3 ≈ 180 events/s of capacity a pod against 150 needed. So no queue overflow, no 503s, and lag stays flat.
4. **mem-160-heap75 (heap 120 MiB): tight but survives.**
   - I expect the working set at 300 events/s around ~120-150 MiB against a 160 MiB limit. V8 collects harder to stay under 120 MiB of heap, so GC time doubles or triples, with a small p99 rise.
   - I'm about 60 % sure there's no OOM kill. If there is one, the reason is `OOMKilled` (non-heap memory), not a V8 heap crash: the live heap of ingest is well under 120 MiB.
5. **mem-160-heap90 (heap 144 MiB): OOM kills.**
   - With 144 MiB allowed, V8 lets the heap grow larger before full GCs. Heap + ~40-60 MiB outside the heap crosses 160 MiB within a few minutes, and the kernel kills the container (`terminated_reasons` = OOMKilled, `restarts_new` ≥ 1). I'm about 60 % sure.
   - Each kill drops a pod for ~10-20 s (restart + readiness). With 2 pods, one kill halves the capacity: in-flight requests on that pod fail and the edge may serve a few errors (`bad_edge_s` > 0, `ingest_ready_min` = 1).
   - Two kills close together would cause a short outage (ready 0).
6. **Heap75 vs heap90:** the bigger heap share makes OOM kills more likely, not less. More heap leaves less room for everything else. The heapPercent guardrail exists for exactly this reason.
7. **All cells:** lost = 0 (an OOM-killed request got no 202), duplicates = 0, no restarts outside ingest-api.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, 12-core host; ingest-api normally 2-6 pods (HPA on 90 % of a 500m request), memory limit 384 Mi, heap 75 % (288 MiB), no CPU limit (ADR 0029) |
| Fault | Helm values override of ingest-api (rolling restart), held 5 min from 60 s, then helm rollback; HPA off in every cell |
| Cells | control (annotation only); CPU 300m and 250m (request = limit); memory 160Mi (request 128Mi) with heapPercent 75 and 90 |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 8 min, fresh tenant per run |
| Steady state | ingest 5xx (1 min) <= 0.1 %, latency-bad (> 50 ms, 1 min) <= 1 %, edge 5xx (1 min) <= 0.1 %, sink lag <= 5 000, no canary loss; recover_within 600 s |
| Matrix | 5 cells x 3 repeats = 15 runs, rotated, ~11 min a run, ~2 h 55 min |
| Dashboard | [I8 - Resource limits.json](../../../../infra/observability/dashboards/stage-7/I8%20-%20Resource%20limits.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I8/run.sh` runs the chaos runner once per (cell, repeat), after waiting until ingest-api is back on its normal release. It flattens each record into a `summary.tsv` row. The baseline is the minute before the override. Fault values are medians of the 15 s samples from 30 s after the override until the rollback, with CPU averaged per pod.
2. Every run is measured. There are no probe runs.
3. For each cell I report the median and range over 3 repeats of:
   - CPU a pod and its share of the limit, the throttled share and throttled time;
   - p50 and p99 (baseline and fault), event-loop lag, GC time, the latency-bad ratio;
   - peak memory and heap, restarts and termination reasons, minimum ready replicas;
   - seconds each check was broken, MTTR, lost and duplicates.

   Every cell is compared with the control.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a restart outside ingest-api;
   - the override or rollback failed (a Helm error);
   - a run that started before the previous one settled (skipped as REFUSED_NOT_SETTLED);
   - host CPU above ~70 % for more than a minute.
5. A run counts against the hypothesis if:
   - a CPU cell shows no throttling, or a throttled share with no p99 rise above the control;
   - its average CPU was near 100 % of the limit (then it's simply too small, not "looks fine");
   - mem-160-heap90 runs without an OOM kill in all 3 repeats.

   I'll also note loss, human action, recovery longer than 600 s, and unexpected alerts.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
