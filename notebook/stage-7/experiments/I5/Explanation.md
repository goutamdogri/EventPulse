# I5 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to find out whether my monitoring can even see a disk filling, and what my data stores do while it fills. The PRD's hypothesis expects a disk-trend alert long before exhaustion, but Stage 7 has no disk alert at all. In the local cluster every volume is a directory on the laptop's disk, so I can't fill a single volume to 95 % here. What I can test locally: which disk metric shows the extra 1 GiB (the per-volume one an alert would use, or only the node one), how close the node gets to kubelet's eviction threshold, and whether the pipeline notices. Once I know, I can say which metric a disk alert has to use, and whether I need a sized-volume run in the cloud to see a store really hit "disk full".

## Hypothesis

A disk filling on a Kafka broker, ClickHouse, or Postgres degrades or stops that component, and an alert on the disk-usage trend should fire long before exhaustion.

The mechanism I think is behind it, here: a 1 GiB file on an unlimited local-path volume takes 1 GiB of the shared laptop disk and nothing else. No store gets near "no space left", so nothing degrades. No disk alert exists, so nothing fires.

## Predictions (written before the run)

The load is 300 events/s for 6 min. 1 GiB is written at 60 s and deleted at 300 s.

1. **Node filesystem free drops by about 1 GiB on every node at once.**
   - The three k3d nodes share docker's disk, so `node_filesystem_avail_bytes{mountpoint="/"}` drops by ~1 024 MB (between 950 and 1 100, because Kafka, ClickHouse and Postgres keep writing during the run) at the fill on all nodes, and comes back at the delete.
   - `node_fs_drop_mb` in the summary ≈ 1 000 for every target.
2. **The per-volume metric sees nothing.** I expect `kubelet_volume_stats_used_bytes` to have no series for ep-data, because local-path is a plain directory without per-volume stats (`pvc_metric = false`).
   - If it does have series, it shows the 1 GiB on the target's PVC only.
   - I'm about 70 % sure.
3. **No DiskPressure, no evictions.** The guard only starts a run when free space ≥ 5 % of the disk + 3 GiB, so after the fill at least 2 GiB stay above the threshold. DiskPressure and evicted stay 0 and the watchdog never trips.
4. **The pipeline doesn't notice.**
   - With fallocate the file costs almost no IO: no p99 change (fill median within ±5 ms of baseline), lag flat, no ingest 5xx, error window 0.
   - If the volume's filesystem does not support fallocate and dd writes 1 GiB, a p99 bump of up to ~100 ms for the few seconds of the write is possible, but the fill-window median (60 s after the start) stays at baseline.
5. **No alert fires.** Stage 7 has no disk alert, so `alerts_after_inject` is empty and MTTD empty. The verdict is confirmed (expect.alerts is empty), but the hypothesis's "an alert should fire long before exhaustion" can't be shown with the current rules.
6. **Nothing lost, MTTR 0** for all 9 runs: lost = 0, duplicates = 0, no restarts.
7. **The same for all three targets.** Locally the target only changes which container writes the file; the disk is the same. Differences between targets should be noise (node free-space drop within ±100 MB).

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse` (1 server + 2 agents), all volumes local-path on the laptop's disk; kubelet eviction at nodefs.available < 5 % |
| Fault | one file of 1 GiB on the target's volume (fallocate, else dd) from an ephemeral debug container, 60 s -> 300 s |
| Targets | ClickHouse (`/var/lib/clickhouse`), one Kafka broker (`/var/lib/kafka/data-0`), the current Postgres core primary (`/var/lib/postgresql/data`) |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 6 min, fresh tenant per run |
| Steady state | ingest 5xx ratio (1 min) <= 0.1 %, sink-clickhouse lag <= 5000, no canary loss; 60 s preflight, 60 s recovery window |
| Guards | before a run: free >= 5 % of the disk + 3 GiB, no node in DiskPressure; during: watchdog at 5 % + 1 GiB; runner aborts at < 2 % free or 30 s of DiskPressure |
| Matrix | 3 targets x 3 repeats = 9 runs, rotated, ~10 min a run, ~1 h 35 min |
| Dashboard | [I5 - Disk fill.json](../../../../infra/observability/dashboards/stage-7/I5%20-%20Disk%20fill.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I5/run.sh` runs the chaos runner once per (target, repeat) and flattens each record into a `summary.tsv` row. Fill-window values are medians of the 15 s samples from 60 s after the fill until the delete; the baseline is the minute before the fill.
2. Every run is measured. There are no probe runs.
3. For each target I report the median and range over 3 repeats of: the node free-space drop, whether the PVC metric exists, DiskPressure and evictions, ingest p99 at baseline and during the fill, peak sink lag, alerts, lost and duplicates.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - any container restart;
   - a run refused by the guard (REFUSED_*) or stopped by the watchdog: no row, re-run after freeing space;
   - host CPU above ~70 % for more than a minute during the fill.
5. A run counts against the hypothesis if acknowledged events were lost, a human had to act, recovery took longer than 360 s, or an alert fired that was not expected. The missing disk-trend alert is reported for all runs together, as a gap in the rules, not per run.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
