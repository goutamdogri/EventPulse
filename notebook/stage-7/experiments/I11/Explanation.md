# I11 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what the processor's autoscaling actually does with bursts of lag:

- whether a fast scale-down makes it flap, and what flapping costs in rebalances and drain time compared with the normal 300 s stabilization;
- how much faster 6 replicas drain a backlog than 1, and whether 8 (more than the partitions) add anything;
- whether scaling up puts Postgres or ClickHouse under pressure.

Then I can say whether the settings in docs/design/autoscaling.md (lagThreshold 75 000, 300 s stabilization, max = partitions) are right, or just safe.

## Hypothesis

Scaling consumers beyond the partition count adds nothing; short cooldowns cause flapping; each scale event triggers rebalances; HPA on CPU misjudges an IO-bound service; scaling consumers up can overwhelm Postgres or ClickHouse.

The mechanism I think is behind it:

- A group can't spread 6 partitions over more than 6 members.
- A fast scale-down drops pods the moment lag dips, so the next burst needs them again.
- Every membership change is a rebalance plus a checkpoint restore.

The CPU part isn't tested here (no consumer scales on CPU).

## Predictions (written before the run)

Load is 500 events/s. One processor pod clears ~3 740 events/s (docs/design/autoscaling.md), so ~3 240/s net while the input continues. events.raw has 6 partitions. A pod start plus checkpoint restore takes ~10-20 s, and KEDA polls every 15 s (5 s in flap-fast).

1. **flap-control: no flapping between bursts.**
   - Each 60 s pause is ~30 000 events. After the resume KEDA brings 1 pod, and the HPA then asks for ⌈30 000 / 10 000⌉ = 3 at most.
   - One pod alone clears 30 000 in ~10 s, so the backlog is mostly gone before pods 2 and 3 are ready.
   - The extra pods stay (300 s stabilization > the 120 s between bursts) until the next pause.
   - `drain_s` ≈ 20-40 s per burst; `scale_downs` ≈ 1-2 (only after the last burst); ~3 scale events a burst.
2. **flap-fast: a scale-down every burst, the same drain.**
   - The extra pods go away 15-30 s after the lag falls (stabilization 0, -100 % per 15 s), so each burst has one more scale-down: `scale_downs` ≈ 4 vs 1-2.
   - That's ~4 more scale events and ~4-8 more rebalances a run than flap-control.
   - `drain_s` is the same within ±10 s, because the scale-down only happens after the backlog is gone. The flapping costs work (rebalances, restores), not lag.
   - I'm about 70 % sure the drain doesn't get worse. With 5 s polling it could scale down while the backlog is still draining.
3. **drain-1: about a minute.** The backlog when the replicas are set is ~500 x 245 s ≈ 122 500. One pod restores 6 partitions (~10-20 s), then drains 122 500 / 3 240 ≈ 38 s. `drain_s` ≈ 50-60 s; throughput peaks at ~3 500-4 000 events/s.
4. **drain-6: faster, but nowhere near 6x.**
   - 6 pods restore in parallel, 1 partition each (~10-20 s). If each still clears ~3 700/s, the backlog is gone in ~6 s, but the host (12 cores shared with Kafka, Postgres, ClickHouse) and Kafka fetch will cap it lower.
   - I predict a throughput peak of 10 000-15 000 events/s and `drain_s` ≈ 25-35 s. That's about 2x faster than drain-1, because start-up dominates.
5. **drain-8: the same as drain-6.**
   - 2 pods hold no partition (`idle_pods_max` = 2) and use almost no CPU.
   - Throughput and `drain_s` within ±10 % of drain-6. Maybe slightly slower, because 8 members take a little longer to agree in a rebalance.
6. **Downstream:**
   - PgBouncer waiting clients stay 0 in every cell (6-8 pods, a few checkpoint connections each).
   - ClickHouse insert p99 rises during the drain in drain-6/8, maybe 1.5-2x its baseline, because the aggregates and the raw sink see a burst.
   - Sink lag peaks higher after drain-6/8 than after drain-1 (the burst moves downstream faster), but stays under 50 000.
7. **All cells:** no ingest errors (the pauses are behind Kafka), lost = 0, duplicates = 0, and no SLO alert. A 4 min stale window isn't enough for a fast burn of freshness over 1 h.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, 12-core host; processor KEDA 1-6 replicas on group `processor` lag (lagThreshold 75 000, polling 15 s, scale-down stabilization 300 s and one pod a minute, scale-up +100 % / +4 pods per 15 s), events.raw 6 partitions; ~3 740 events/s a pod |
| Fault | flap cells: values override of processor (lagThreshold 10 000; flap-fast also polling 5 s, cooldown 15 s, scale-down 0 s / -100 % per 15 s) from 30 s, pauses (paused-replicas 0) of 60 s at 90, 270, 450, 630 s; drain cells: pause 60-300 s, then paused-replicas 1, 6 or 8 from 305 s for 4 min |
| Cells | flap-control, flap-fast, drain-1, drain-6, drain-8 |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 500 events/s through Envoy (14 or 12 min), fresh tenant per run |
| Steady state | ingest 5xx (1 min) <= 0.1 %, edge 5xx (1 min) <= 0.1 %, processor lag <= 5 000, sink lag <= 50 000, no canary loss; recover_within 600 s |
| Matrix | 5 cells x 3 repeats = 15 runs, rotated, ~4 h 30 min with the settle waits |
| Dashboard | [I11 - Autoscaling consumers.json](../../../../infra/observability/dashboards/stage-7/I11%20-%20Autoscaling%20consumers.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I11/run.sh` runs the chaos runner once per (cell, repeat), after waiting until the processor is back at 1 replica, unpaused, on its normal ScaledObject and with no lag. It flattens each record into a `summary.tsv` row.
2. Every run is measured. There are no probe runs.
3. For each cell I report the median and range over 3 repeats of:
   - peak replicas, scale events, scale-downs, rebalances;
   - drain time per resume, peak throughput, restores;
   - pods with and without partitions;
   - PgBouncer and ClickHouse peaks, sink lag;
   - alerts, lost and duplicates.

   Flap cells are compared with each other, and drain cells with each other.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a container restart in ep-*;
   - a Helm or annotation failure;
   - a run that started before the processor settled (skipped as REFUSED_NOT_SETTLED);
   - host CPU above ~85 % for more than a minute outside the drain.
5. A run counts against the hypothesis if:
   - flap-fast has no more scale-downs or rebalances than flap-control;
   - drain-8 drains clearly faster than drain-6 (more than ~20 %);
   - drain-6 is no faster than drain-1.

   I'll also note PgBouncer waiting clients or a ClickHouse insert p99 above 2x its baseline as "scaling up pressured a store", for or against.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
