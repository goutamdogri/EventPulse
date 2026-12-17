# I7 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know which layer of my release process stops each kind of bad build, and how many users are exposed before it does. I ship five deliberately bad ingest-api builds through the real pipeline (`deploy.sh`) under 300 events/s: crash at start, never ready, +80 ms, 5 % errors, and a memory leak. For each one I record what detected it, when, and how long users saw it. Once I know, I can decide whether the bake is enough, what a stuck rollout costs (Helm's 300 s timeout), and whether I need an alert for what the pipeline can't see (a slow leak).

## Hypothesis

A crash-looping image is stopped by readiness probes and rolling update settings. A subtle regression (slower p99, wrong config, memory leak) is caught only by SLO alerts or canary analysis.

The mechanism I think is behind it:

- `maxUnavailable: 0` means an unready new pod never replaces an old one, so crashloop and notready never take traffic.
- slow and errors pass readiness, roll out to all pods, and are caught by the bake, which is EventPulse's "canary analysis".
- leak looks healthy for minutes, so it passes the 3 min bake, and no SLO alert or memory alert exists to catch it later.

## Predictions (written before the run)

All times count from the deploy at 60 s into the run. deploy.sh starts with a 60 s baseline, so the upgrade begins at about +60 s.

1. **crashloop: no user impact, slow release.**
   - The new pod exits at start and restarts in back-off. The watcher flags "crashloop" ~10-20 s after the upgrade starts (`pipeline_detect_s` ≈ 10-20).
   - Both old pods keep serving: every steady-state check stays green (`visible_after_s` empty, `bad_*_s` = 0, `ingest_ready_min` = 2).
   - Helm only gives up at its 300 s timeout, so the rollback comes ~300-330 s after the upgrade start. `pipeline_result` = rolled_back and `pipeline_total_s` ≈ 400-430 s.
   - The bad version never reports in `ep_build_info`.
2. **notready: the same, detected later.** The watcher flags it at 60 s (NOTREADY_S), there are no restarts, and the timing is otherwise like crashloop. No user impact.
3. **slow: rolled out, then caught by the bake.**
   - The rollout finishes in ~30-60 s. From then on every request takes +80 ms, so p99 ≈ baseline (~20-30 ms) + 80 ≈ 100-110 ms. The latency-bad ratio (> 50 ms) goes to ~1.0 and breaks the steady state within ~30-60 s of the first new pod.
   - The bake needs the 1 min p99 above baseline + 40 ms for two samples in a row: detection ~30-60 s into the bake, so `pipeline_detect_s` ≈ 90-130 after the upgrade start. Rollback ~30-60 s.
   - Users are exposed for ~2-3 min (`bad_latency_s` ≈ 120-200, the 1 min window included).
   - No alert: the latency fast burn needs > 14.4 % bad over 1 h, and 3 min of ~100 % is ~5 %.
4. **errors: rolled out, then caught by the bake.**
   - 5 % of requests answer 500 once all pods are new (~2.5 % while one of two is new). The ingest 5xx check (0.1 %) breaks within ~15-30 s of the first new pod.
   - The bake's 5xx limit is 1 %, so detection comes about as fast as for slow (`pipeline_detect_s` ≈ 90-130).
   - k6 sees about 300/s x 5 % x ~150 s ≈ 2 000-2 500 500s per run.
   - No page: the availability fast burn needs > 1.44 % over 1 h, and 5 % for ~3 min is ~0.25 %.
5. **leak: passes everything, then OOM-kills both pods together.**
   - The pipeline says `success` (bake passed). Memory grows ~18 MB/min per pod (150 events/s x 2 KiB; the 5 req/s of the pipeline load is negligible) from ~150 MB.
   - It reaches the 384 Mi limit ≈ (403 - 150) / 18 ≈ 13-14 min after the rollout. `oom_after_s` ≈ 900-1 000 s after the deploy; `mem_peak_mb` close to 384.
   - Both pods leak at the same rate from about the same start, so they're OOM-killed within seconds of each other. The edge serves 503s for ~10-30 s until a restarted pod is Ready, so the edge check breaks (`bad_edge_s` > 0, `ingest_ready_min` 0 or 1).
   - `restarts_new` = 2 or more, no alert fires, and MTTD is empty. Nothing in Stage 7 catches the leak: this is the hypothesis's "caught only by SLO alerts", and even those don't fire.
6. **Across modes:** no data is lost in any run (`lost` = 0; a 500 or a 503 never promised anything). No restarts outside ingest-api. The hypothesis holds for crashloop and notready. For slow and errors it's half right: they're caught by the bake (canary-style analysis), not by SLO alerts. For leak it's wrong in a worse way than it says: nothing catches it.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, ingest-api 2 replicas (HPA min 2), memory limit 384 Mi, V8 heap 288 MiB, rolling update maxSurge 1 / maxUnavailable 0 |
| Fault | a BAD_MODE ingest-api build (crashloop, notready, slow +80 ms, errors 5 %, leak 2 KiB/event) shipped through `scripts/k8s/deploy.sh` at 60 s: 60 s baseline, upgrade (Helm timeout 300 s, watcher), smoke, 180 s bake, automatic rollback |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 9 min (leak 20 min), fresh tenant per run; plus deploy.sh's own 5 req/s |
| Steady state | ingest 5xx (1 min) <= 0.1 %, latency-bad (> 50 ms, 1 min) <= 1 %, edge 5xx (1 min) <= 0.1 %, sink lag <= 5 000, no canary loss; recover_within 600 s (leak 1200 s) |
| Matrix | 5 modes x 3 repeats = 15 runs, rotated, ~13 min a run (leak ~24), ~4 h; images built once at the start |
| Dashboard | [I7 - Bad deploy.json](../../../../infra/observability/dashboards/stage-7/I7%20-%20Bad%20deploy.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I7/run.sh` builds the bad images once, then runs the chaos runner once per (mode, repeat). Before each run it waits until ingest-api is back on the good version. It flattens each run's record and the pipeline's `deploy.json` into a `summary.tsv` row.
2. Every run is measured. There are no probe runs.
3. For each mode I report the median and range over 3 repeats of:
   - the pipeline's result, detection reason, `pipeline_detect_s`, rollback time and total time;
   - when the bad version served (first/last);
   - `visible_after_s` and the check, and seconds each check was broken;
   - peak 5xx and latency-bad ratio, p99, minimum ready replicas;
   - restarts, OOM time, peak memory;
   - alerts by SLO, lost and duplicates.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a restart outside ingest-api;
   - a run that started before the previous one settled (REFUSED_NOT_SETTLED is skipped, not discarded);
   - a pipeline that failed for a reason other than the bad build (image not found, Helm error on the old version);
   - host CPU above ~70 % for more than a minute.
5. A run counts against the hypothesis if crashloop or notready served any traffic (users saw errors or latency), if slow or errors were stopped by something other than readiness, the bake or an SLO alert, or if a leak was caught by an SLO alert after all. I'll also note lost events and human action.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
