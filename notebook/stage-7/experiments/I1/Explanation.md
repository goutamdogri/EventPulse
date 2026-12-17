# I1 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know which EventPulse components really survive losing a pod while events are flowing, and which ones hide a single point of failure. Stage 7 put everything in Kubernetes with replicas, KEDA, Sentinel and PDBs, but I have never actually killed anything under load to see if that pays off. When I know the answer, I can say for each component whether a crash costs failed requests, lost events, or only time. Then I can decide where a second replica or automatic failover is worth it, and what the cloud re-run (with real node loss) has to look at.

## Hypothesis

Killing any single stateless pod causes no failed acknowledged requests beyond a brief window and no data loss. Killing a consumer pod causes a rebalance and a recovery without anyone stepping in.

The mechanism I think is behind it:

- ingest-api has a second replica and only answers 202 after Kafka has the event (`acks=all`), so a crash can fail in-flight requests but never lose an acknowledged one.
- The consumers commit after their work, so a crash re-reads at most a batch (duplicates, no loss), and the replacement pod picks up the partitions.
- Kafka has 3 brokers with `min.insync.replicas = 2`, so one can go.
- Redis has Sentinel, and ingest treats Redis as optional (idempotency fails open, the limiter falls back to local limits).
- The Postgres core primary has no automatic failover. I expect it to survive only because the StatefulSet restarts it fast, which is the hidden SPOF I want to see.

## Predictions (written before the run)

The load is 300 events/s, and the kill is at 90 s of 5 min.

1. **ingest-api (2 replicas):** a handful of failed requests, no loss.
   - In flight on one pod: 150 req/s per pod x ~20 ms per request = ~3 requests. On top of that, the requests Envoy sends to the dead pod before its endpoint is removed (~1-2 s). Envoy retries those once (`connect-failure` / `reset-before-request`) on the other pod.
   - I predict fewer than 20 non-202 responses in k6, a server error window of at most 10 s, `lost = 0`, no alert, and a replacement Ready in 20-40 s.
   - MTTR about 60-70 s, mostly the 60 s recovery window itself.
2. **sink-clickhouse-raw (1 replica):** ingest is not affected at all (0 extra errors), because Kafka decouples it.
   - The sink group stalls until the replacement owns the partitions: the session timeout (~30 s, a guess based on processor's default) or the pod start (~10-20 s), whichever is longer, so ~30-45 s.
   - Peak lag ≈ 300/s x 30-45 s = 9 000-13 500 events. That is above the 5 000 limit, so it counts as an impact.
   - Drain at ~4 460 events/s (the measured single-pod rate from the KEDA test) minus the 300/s arrival rate: 13 500 / 4 160 ≈ 3 s.
   - Duplicates > 0 (up to one uncommitted batch), `lost = 0`. MTTR about 45 s + the 60 s window ≈ 100-110 s, inside the 120 s limit.
3. **processor (1 replica):** the same stall as the sink, plus a state restore from the changelog before it consumes again.
   - Peak lag ~10 000-15 000. Recovery 60-120 s before the window, so MTTR 120-180 s.
   - This is the consumer I think is most likely to go over its `recover_within` (180 s).
4. **rule-engine and notifier (1 replica each):** no ingest errors. Their topics (aggregates.out, actions.pending) carry far fewer messages than events.raw, so lag stays small and may never cross the 1 000 / 300 limits.
   - MTTR could then be 0 (no steady-state violation), even though the pod was down for ~30-45 s. That is a blind spot of the steady state, not real resilience.
5. **One Kafka broker (of 3):** the dead broker's partition leaders move within a few seconds, and producers waiting on it retry.
   - Ingest p99 jumps to around 1 s for a few seconds. Maybe a few 503s, but under 1 % of the 300/s during ~5 s, so fewer than ~15.
   - `kafka_brokers` goes 3 -> 2, so no KafkaBrokersDown (that needs < 2). `lost = 0`.
   - The broker is back and Ready in 60-120 s (Strimzi start + log recovery), but the steady state recovers long before that.
6. **Redis primary:** Sentinel needs 3 s (down-after) + a few seconds to promote, so Redis is gone for ~5-10 s.
   - Ingest fails open, so I predict **no** 5xx and a p99 spike (command timeouts until the breaker opens), 0 lost.
   - If I see 503s here, ingest depends on Redis more than I think.
7. **Postgres core primary:** ingest does not touch core Postgres, so 0 ingest errors and a clean audit.
   - The heartbeat writes show a gap of about the pod restart, ~15-30 s. That is less than the 3 min PostgresCoreDown needs (2 min rate window + 1 min `for`), so no page.
   - The verdict will probably say "confirmed". I expect the real finding to be that nothing failed over and nothing alerted.
8. **Across all 24 runs:** `lost = 0` everywhere, no human action, and no page.
   - If any component loses acknowledged events, it will be ingest-api (a 202 before the Kafka ack) or the sink (a commit before the insert). Both would be bugs, not tuning.

What I expect NOT to change: the 202 rate for consumer, Redis and Postgres kills (it should stay at ~300/s), and the other components' lag.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse` (context `k3d-eventpulse`), the whole platform from `make k8s-deploy`, nothing pinned |
| Components | ingest-api 2 replicas, sink-clickhouse-raw / processor / rule-engine / notifier 1 each (KEDA), Kafka 3 combined brokers (min ISR 2), Redis primary + replica + 3 Sentinels, Postgres core pair (manual failover) |
| Fault | one pod of the component, `kubectl delete pod --force --grace-period=0`, at 90 s |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, fresh tenant per run |
| Steady state | 1 min ingest error ratio <= 0.1 %, the component's group lag under its limit, no canary loss; 120 s preflight, 60 s recovery window |
| Matrix | 8 components x 3 repeats, rotated order, 5 min load + recovery, ~24 x 9.5 min ≈ 4 h |
| Dashboard | [I1 - Kill pods under load.json](../../../../infra/observability/dashboards/stage-7/I1%20-%20Kill%20pods%20under%20load.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I1/run.sh` runs the chaos runner once per (component, repeat). The runner does the preflight, starts the load, kills the pod, waits for recovery, runs the audit and writes the record. `run.sh` flattens each record into one row of `summary.tsv`.
2. Every run is measured. There are no probe runs: the only extra work is the Redis / Postgres primary lookup, which happens before the run starts.
3. For each component I report the median and range over the 3 repeats of: non-202 count (k6), server error window, MTTR, pods-ready time, peak lag, peak p99, lost and duplicates, and alerts.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0 (the generator was the limit);
   - a container restart of a pod that was not the victim (a second fault);
   - the run aborted for a reason other than the kill itself (preflight never held, injection failed);
   - host CPU above ~70 % for more than a minute around the kill.

   A discarded run is reported, not hidden, and re-run if there's time.
5. A run counts against the hypothesis if acknowledged events were lost, a page fired, a human had to act, or recovery took longer than `recover_within`. I'll say which of those it was.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
