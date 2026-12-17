# I9 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know which probe mistakes actually hurt ingest-api, and how much, compared with the probes ADR 0030 chose (readiness checks Kafka, liveness doesn't). I try an aggressive liveness probe at a normal load and at a heavy one, no readiness probe, and a liveness probe that checks Kafka during a 60 s Kafka partition. Each one runs next to a control with the same rollouts and load. Once I know, I can say whether ADR 0030's rules prevent real failures or only theoretical ones, and how long a probe-made restart storm adds to an outage.

## Hypothesis

An aggressive liveness probe under load restarts healthy pods in a loop; no readiness probe sends traffic to cold pods; a dependency-checking liveness probe turns a database blip into a full restart storm.

The mechanism I think is behind it:

- **Aggressive liveness:** the probe fails as soon as the event loop answers `/healthz` later than 1 s. That needs a really busy loop, so only near the CPU knee.
- **No readiness:** new pods take traffic before the Kafka producer is connected.
- **Dependency-checking liveness:** a Kafka cut fails `/readyz` on every pod, the kubelet restarts them all, and they keep failing (the cut survives restarts) until the heal, then wait out their back-off.

## Predictions (written before the run)

The override comes at 60 s and the rollback at 360 s; in the blip cells Kafka is cut from 150 s to 210 s. Times in the row count from the override. The calibration I use: ~1.3m CPU per event/s + 16m idle a pod; one event loop saturates near 850m; p99 is under 50 ms up to ~600 events/s on one pod; the HPA target is 450m a pod.

1. **live-aggr-400: no restarts.**
   - 200 events/s a pod is ~276m, so event-loop lag stays at a few milliseconds, far below the 1 s timeout.
   - `restarts_new` = 0 in all 3 runs (I'm about 80 % sure), and no impact beyond what the rollouts alone cause.
   - The hypothesis's "restarts healthy pods in a loop" doesn't happen at this load.
2. **live-aggr-1200: a few restarts, no loop.**
   - 2 pods at 600 events/s each is ~800m, close to the knee. The HPA wants ⌈2 x 800 / 450⌉ = 4 pods and gets them in ~30-60 s.
   - The risky moments are the rollout (cold pods taking a share of 1200/s) and the minute before the HPA catches up. A cold pod's JIT and GC can push lag past 1 s for a moment, so one probe fails and the pod is restarted.
   - I predict 0-3 restarts a run (median 1), all in the first ~2 min after the override, and no CrashLoopBackOff.
   - p99 and latency-bad are worse than control-1200 only around those restarts.
3. **control-1200: the load alone.** No restarts. A p99 rise (maybe to 100-300 ms) during the rollout and before the HPA adds pods; latency-bad above 1 % for ~1-2 min; no 5xx.
4. **no-readiness: errors at each rollout.**
   - A new pod joins the Service as soon as its startup probe (`/healthz`) passes, before its producer is connected (~1-3 s). The first requests to it fail or wait for the send timeout, and some answer 503.
   - I expect a short burst of 5xx at the override's and the rollback's rollouts: ~50-500 failed requests a rollout. The ingest 5xx and edge checks break for ~1 min each time (`bad_errors_s` ≈ 60-120).
   - I'm about 60 % sure. ingest-api might buffer the first requests until the producer is ready, and then show only a p99 bump.
5. **blip-normal: like I4, shorter.**
   - Readiness takes both pods out ~6-10 s after the cut, and Envoy answers 503 until the heal. No restarts.
   - After the heal: the producer reconnects and readiness passes in ~10-20 s. The 1 min edge window then clears ~60 s later, so `recovered_after_s` ≈ 60-80 s.
   - ErrorBudgetFastBurn probably doesn't fire: the server-side SLI sees almost none of Envoy's 503s (the I4 blind spot). So the expected alert will likely be missing.
6. **blip-dep-liveness: a restart storm that slows recovery.**
   - `/readyz` fails within ~2-4 s of the cut. Liveness (every 10 s, 3 failures) restarts each container ~25-35 s after the cut, so both pods within seconds of each other.
   - The restarted containers pass the startup probe (`/healthz`), then fail liveness again (Kafka is still cut), so a second restart comes ~30 s later, if the cut is still on.
   - I predict 2-4 restarts in total, and back-off waiting at the heal (`crashloop_max` ≥ 1).
   - After the heal, each pod first waits out its back-off (10-20 s), then starts (~5-10 s) and connects. Recovery after the heal is ~20-40 s slower than blip-normal: `recovered_after_s` ≈ 90-120 s against 60-80 s.
   - Users see the same 503s during the cut, plus 20-40 s more after it. Nothing lost.
7. **All cells:** lost = 0, duplicates = 0, no restarts outside ingest-api. The restart-storm abort (30 in 5 min) doesn't trigger.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, 12-core host; ingest-api HPA 2-6 pods (450m target), no CPU limit, memory limit 384 Mi; normal probes: readiness `/readyz` 2 s x 3, liveness `/healthz` 10 s x 3 (2 s timeout), startup `/healthz` |
| Fault | Helm values override of ingest-api's probes (rolling restart) from 60 s for 5 min, then helm rollback; blip cells: iptables DROP ingest-api <-> Kafka brokers 150-210 s |
| Cells | aggressive liveness (2 s / 1 s / 1) at 400 and 1200 events/s; control at 1200; no readiness; Kafka blip with normal probes; Kafka blip with liveness on `/readyz` |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 400 or 1200 events/s through Envoy, 8 min, fresh tenant per run |
| Steady state | ingest 5xx (1 min) <= 0.1 %, latency-bad (1 min) <= 1 %, edge 5xx (1 min) <= 0.1 %, sink lag <= 5 000 (20 000 at 1200/s), no canary loss; recover_within 600 s |
| Matrix | 6 cells x 3 repeats = 18 runs, rotated, ~12 min a run, ~3 h 35 min |
| Dashboard | [I9 - Probes.json](../../../../infra/observability/dashboards/stage-7/I9%20-%20Probes.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I9/run.sh` runs the chaos runner once per (cell, repeat), after waiting until ingest-api is back on its normal release. It flattens each record into a `summary.tsv` row.
2. Every run is measured. There are no probe runs.
3. For each cell I report the median and range over 3 repeats of:
   - restarts and the first restart's time, CrashLoopBackOff, probe failures;
   - minimum ready and maximum total pods, peak CPU and event-loop lag;
   - p99, peak ingest 5xx and edge 5xx;
   - seconds each check was broken, recovery after the fault, alerts;
   - lost and duplicates.

   Each cell is compared with its control.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0 (at 1200 events/s, also check the generator kept up);
   - a restart outside ingest-api;
   - a Helm or injection failure;
   - a run that started before the previous one settled (skipped as REFUSED_NOT_SETTLED);
   - host CPU above ~70 % for more than a minute in a 400 events/s cell. At 1200/s a busy host is part of the load: I note it, not discard.
5. A run counts against the hypothesis if:
   - live-aggr-1200 restarts no more pods than control-1200 in all 3 repeats (no restart loop);
   - no-readiness shows no more errors at its rollouts than blip-normal's rollout;
   - blip-dep-liveness has no restarts, or recovers as fast as blip-normal.

   I'll also note loss, human action and missing or unexpected alerts.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
