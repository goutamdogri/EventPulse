# I3 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what EventPulse does when Kafka, Redis or Postgres gets slow or lossy instead of dying: does the slowness show up as proportional latency, does a timeout turn it into an outage, or do breakers and fallbacks absorb it? Gray failures like this are more common than clean crashes, and my timeouts were set in earlier stages without being tested at system level in the cluster. The answer tells me which timeout budgets and failure policies actually protect the ingest SLOs. It also tells me where a link is in the dangerous zone of "slow but still under the timeout".

## Hypothesis

Added latency or loss to Kafka, Redis, or Postgres raises p99 proportionally. Missing timeouts convert slowness into outages. Circuit breakers and bounded queues limit damage.

The mechanism I think is behind it:

- **Kafka** is on the request path with no fallback (a 202 means "Kafka has it"), and each pod has one batch in flight. Kafka delay goes straight into latency, roughly doubled by queueing, but not into errors, because the send timeout (5 s) is far above 200 ms.
- **Redis** has a 50 ms command timeout, a breaker and fail-open. A Redis delay above 50 ms makes ingest treat Redis as down and skip it, so latency should barely move. A delay just around 50 ms is the gray zone.
- **Postgres** is not on ingest's path (API keys are cached). On the rule-engine, extra round trips slow each batch, but at this load there is so much slack that no lag builds.

## Predictions (written before the run)

The load is 300 events/s (150/s per ingest pod). The fault runs from 60 s to 240 s, and the numbers below are medians of the fault window (60-180 s into the fault). The baseline ingest p99 is assumed to be ~20 ms.

1. **Kafka +200 ms (±20): proportional, with a factor 2, no errors.**
   - Send time S ≈ 5 ms + 200 ms ≈ 205 ms (Kafka send p99 about 220-230 ms with the jitter).
   - A request waits 0 to S for the batch in flight, plus S for its own, so latency is S to 2S: p50 ≈ 1.5 x 205 ≈ 310 ms and p99 ≈ 2 x 225 ≈ 450 ms.
   - Batches hold ~150/s x 0.205 s ≈ 31 messages, far under 500, so no rejections and no 503s. Error window 0.
   - In flight ≈ 300/s x 0.31 s ≈ 95.
   - Latency SLI ≈ 0 % under 50 ms during the fault. No page (prediction 8).
2. **Kafka +50 ms (±5):** the same shape. S ≈ 55 ms, p50 ≈ 80 ms, p99 ≈ 115 ms, no errors. The latency SLI is still near 0, since even S alone is above 50 ms.
3. **Kafka 1 % loss: the tail, not the median.**
   - Each pod sends roughly 100 small batches/s at baseline, so ~1 batch/s per pod loses a packet and waits for the >= 200 ms RTO.
   - With one batch in flight, everything queued behind it waits too: ~1 stall/s x 0.2 s ≈ 20 % of the time a pod is stalled.
   - p50 stays near baseline (< 30 ms). p99 lands at 200-300 ms, so higher than with the 50 ms delay.
   - No errors.
4. **Redis +200 ms: absorbed, availability kept.**
   - Every command passes the 50 ms timeout. After 5 timeouts the breaker opens, and requests go `fail_open` at ≈ 300/s.
   - Only the half-open trial request every 2 s cooldown pays 50 ms, so the p99 rises by at most a few ms (< 40 ms total) and p50 is unchanged.
   - 0 errors, 0 lost. Redis errors/s are tiny (one per cooldown per pod), not 300/s.
5. **Redis +50 ms (±5): the worst Redis cell, the gray zone.**
   - About half the commands arrive under 50 ms and succeed slowly, half time out. Failures are not 5 in a row often enough to keep the breaker open, so most requests pay ~45-50 ms per Redis call, plus the timeouts.
   - p50 ≈ 70-120 ms (one or two Redis calls per request) and p99 ≈ 120-150 ms, clearly worse than the 200 ms cell.
   - fail_open somewhere between 10 % and 60 % of requests. No errors.
6. **Redis 1 % loss:** ~1 % of commands hit an RTO and time out at 50 ms, and the breaker stays closed.
   - p99 ≈ baseline + 50 ms ≈ 70 ms, with fail_open ≈ 1-3 % of requests (3-9/s). No errors.
7. **Postgres (rule-engine -> PgBouncer):** ingest p99 unchanged (within ±5 ms of baseline) in all three Postgres cells.
   - rule-engine batch p99 rises by about the delay times the round trips per batch. With ~5 statements per batch, that is ≈ +1 s at 200 ms, ≈ +250 ms at 50 ms, and occasional +200 ms with loss.
   - rule-engine lag stays under its 1 000 limit: aggregates.out carries few messages per second, far below even 1 batch/s of capacity. So MTTR 0 and the verdict "confirmed", although the component is 5-10x slower.
8. **Across all cells:**
   - No 503s, no rejections, `lost = 0`, no page. ErrorBudgetFastBurn needs ~8.6 min of fully bad traffic in its 1 h window, and the fault lasts 3 min.
   - The latency budget is used visibly in the Kafka cells and in Redis +50 ms, and not at all in the Postgres cells.
   - The hypothesis's "proportional" part holds for Kafka (linear, with a factor of ~2 from queueing) and fails for Redis, where the timeout caps it. "Missing timeouts convert slowness into outages" doesn't appear, because every link I test has a timeout below the fault or slack above it.

What I expect NOT to change: the 202 rate (300/s) in every cell, the consumers' lag in the Kafka and Redis cells (the fault is only on ingest's egress), and memory (the queues stay far from their bounds).

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, whole platform, ingest-api 2 replicas, nothing pinned |
| Fault | tc netem (prio + u32 filters to the destination's pod and Service IPs) in the source pods via an ephemeral debug container; delay 50 ms ±5, 200 ms ±20, or loss 1 %; from 60 s for 3 min |
| Links | ingest-api -> Kafka brokers; ingest-api -> Redis main pair; rule-engine -> PgBouncer |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 5 min, fresh tenant per run |
| Steady state | 1 min ingest error ratio <= 0.1 %, link's lag (sink-clickhouse <= 5000 / rule-engine <= 1000), no canary loss; 60 s preflight, 60 s recovery window, recover_within 300 s |
| Matrix | 3 links x 3 faults x 3 repeats = 27 runs, rotated order, ~9 min a run, ~4 h |
| Dashboard | [I3 - Network latency and loss.json](../../../../infra/observability/dashboards/stage-7/I3%20-%20Network%20latency%20and%20loss.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I3/run.sh` runs the chaos runner once per (link, fault, repeat) and flattens each record into a `summary.tsv` row.
   - The baseline is the median of the 15 s samples in the minute before the fault.
   - The fault value is the median between 60 s and 180 s after the injection. The `[1m]` rates need a minute to show only faulty traffic.
2. Every run is measured. There are no probe runs.
3. For each cell I report the median and range over 3 repeats of:
   - p99 base -> fault and the ratio;
   - Kafka send p99 and rule-engine batch p99, base -> fault;
   - fail-open/s and Redis errors/s;
   - 503/s and rejections/s;
   - error window, peak lag, alerts;
   - latency and availability budget used, and the audit.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a container restart during the run;
   - the run aborted for a reason other than the fault;
   - host CPU above ~70 % for more than a minute in the fault window;
   - a baseline ingest p99 above 50 ms (the system was not healthy before the fault).
5. A run counts against the hypothesis if acknowledged events were lost, a page fired, a human had to act, or recovery took longer than 300 s. For the "proportional" part I compare the measured p99 increase with the predicted one per cell.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
