# I12 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know, for each way the alerting chain can break, whether anyone finds out, how long it takes, and what pages are lost meanwhile:

- Prometheus down (short and long);
- Alertmanager down;
- pages routed to nobody.

With that I can say what the deadman checker actually covers, what its real detection time is (not just its 3 min setting), and which failure it can't see at all, so I know what else the system needs.

## Hypothesis

Adding a high-cardinality label (such as a tenant id) to a hot metric blows up Prometheus memory; a down Prometheus or Alertmanager leaves you blind unless something watches the watchers.

The mechanism I think is behind it:

- Without Prometheus nothing is evaluated, and without Alertmanager nothing is sent.
- The Watchdog → deadman path turns that silence into an alarm, but only for breaks on its own path.

The cardinality part isn't tested here (the runner sends one tenant).

## Predictions (written before the run)

The fault starts at 2 min. Timings that matter:

- Prometheus resends firing alerts every 1 min with an endsAt ~4 min ahead.
- The Watchdog route repeats every 1 min (group_interval 1 min).
- The deadman alarms after 180 s without a heartbeat and checks every 10 s.
- Probe pages are posted every 30 s and delivered after group_wait 30 s.

1. **control: nothing.** No deadman alarm, heartbeat age under ~70 s, every probe delivered, delay ≈ 30-35 s, no probe lost.
2. **prom-down-6m: the deadman probably never alarms.**
   - Alertmanager keeps the Watchdog until its endsAt, so the last heartbeat comes ~3-4 min after the stop. The deadman would alarm ~3 min after that, at ~6-7.5 min.
   - Prometheus is back at 6 min, needs ~30-60 s to replay its WAL, and the Watchdog then reaches the deadman within a minute.
   - I predict no alarm in at least 2 of 3 runs (`deadman_alarm` false, `heartbeat_gap_max_s` ≈ 150-200 s).
   - Probe pages are delivered as normal, because Alertmanager is up. So a 6 min Prometheus outage goes unnoticed while nothing is evaluated.
3. **prom-down-10m: an alarm after ~7 min.** The heartbeats stop at `beats_stopped_after_s` ≈ 180-240 s, and the deadman alarms at `deadman_alarm_after_s` ≈ 360-430 s. Probes delivered. Prometheus' data has a ~10 min gap (`prom_gap_s` ≈ 600-660).
4. **am-down: an alarm after ~3 min, pages lost.**
   - The last heartbeat was 0-60 s before the stop, so `deadman_alarm_after_s` ≈ 120-190 s.
   - Every probe posted during the 6 min fails (`fault_post_failed` ≈ 12) and is lost. Probes are posted once, while real alerts would be re-sent by Prometheus after Alertmanager is back.
   - Alertmanager may lose its in-memory state on restart, so probes posted just before the stop may not be delivered either.
5. **misroute: no one notices.**
   - No deadman alarm (the Watchdog has its own route).
   - ~12 probes posted in the fault window are accepted. The ones posted early in it go to the blackhole and are never delivered.
   - The ones posted in the last ~2 min are still active at the revert, so they get re-routed to the pager and delivered late (delay up to ~2.5 min).
   - I predict `fault_probes_delivered` ≈ 3-5 of ~12, all after the revert, and the rest lost.
6. **All cells:** ingest errors 0, lost = 0 (monitoring isn't on the data path), no restarts. The runner's own MTTD is null for the Prometheus cells (it was blind).

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, 12-core host; kube-prometheus-stack (`kps-prometheus`, `kps-alertmanager`) in ep-observability, scrape and evaluation every 15 s; deadman (tools/canary MODE=deadman) in ep-app, silence 180 s, check every 10 s; Watchdog route group_interval / repeat 1 min; pager route group_wait 30 s; receivers on webhook-sim |
| Fault | from 2 min: Prometheus CR replicas 0 for 6 or 10 min; Alertmanager CR replicas 0 for 6 min; live Alertmanager config with pager routes sent to blackhole for 6 min; control: the same patch from pager to pager |
| Cells | control, prom-down-6m, prom-down-10m, am-down, misroute |
| Watcher | run.sh reads the deadman's /metrics every 10 s and posts a probe page (own group, active 2 min) every 30 s, both through the API server proxy; webhook-sim deliveries read after each run |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 100 events/s through Envoy, 12 min (16 for prom-down-10m), fresh tenant per run |
| Steady state | Prometheus up, Alertmanager up, ingest 5xx (1 min) <= 0.1 %, no canary loss; recover_within 300 s |
| Matrix | 5 cells x 3 repeats = 15 runs, rotated, ~4 h 30 min |
| Dashboard | [I12 - Who watches the watchers.json](../../../../infra/observability/dashboards/stage-7/I12%20-%20Who%20watches%20the%20watchers.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I12/run.sh` runs the chaos runner once per (cell, repeat), with the watcher beside it, after waiting until the pipeline is whole. It flattens each record, the watcher's file and webhook-sim's deliveries into a `summary.tsv` row.
2. Every run is measured. There are no probe runs (the probe pages are part of each run).
3. For each cell I report the median and range over 3 repeats of:
   - whether and when the deadman alarmed, and when the heartbeats stopped;
   - probe pages failed, delivered and lost in the fault window, and their delay;
   - Prometheus' data gap, series and memory;
   - ingest errors, lost.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a restart in ep-observability or ep-app;
   - a stop or config patch that failed;
   - a run that started before the pipeline was whole (skipped as REFUSED_NOT_SETTLED);
   - more than 2 watcher samples in a row where the deadman couldn't be read, outside a cell that explains it.
5. A run counts against the hypothesis if:
   - Prometheus or Alertmanager is down for 10 or 6 min and the deadman doesn't alarm;
   - or no probe page is lost while Alertmanager is down or misrouted.

   I'll also note a misroute that the deadman did catch (that would mean the Watchdog shares the pager route, against the config).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
