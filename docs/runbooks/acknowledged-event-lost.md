# Runbook: an acknowledged event was lost (S7-F9)

Alert: `AcknowledgedEventLost` (page): the canary (`tools/canary`) sent an event, ingest-api answered 202, and the
event is not in ClickHouse `events_raw` after the grace period (default 60 s). Also `CanaryStalled` (ticket): the canary
has not had an event acknowledged for 10 minutes, so a loss would go unnoticed.

## Symptoms

- `increase(ep_canary_lost_total[10m]) > 0`; the canary's log has one error line per lost event:
  `canary: an ACKNOWLEDGED event is not in ClickHouse after the grace period` with its `event_id` and `acked_at`.

## Impact

EventPulse broke its one unconditional promise: an acknowledged event is durable and will be counted. If the canary's
event was lost, tenant events acknowledged at the same time may have been lost too. This is a correctness incident, not
a latency one: the error budget policy says stop the line (no deploys) until it is understood.

## Likely causes

1. The raw sink did not write it (yet): sink-clickhouse stalled or far behind, so the event is in Kafka but not in
   ClickHouse after 60 s. Then it is late, not lost: check before declaring loss (freshness burns too).
2. Kafka lost an acknowledged record: `acks=all` with `min.insync.replicas=2` should prevent it; an unclean leader
   election (disabled) or a broker volume lost would break it.
3. The sink skipped it: an offset committed before the insert (a regression of S2's guarantee), or a dedup bug that
   treated it as a duplicate.
4. The canary's lookup is wrong (ClickHouse reader user, database name), not a loss: `ep_canary_check_errors_total`.

## Diagnosis steps

1. Is it late or lost? Look the event up now, 5 minutes later:
   `SELECT * FROM eventpulse.events_raw WHERE tenant_id = '__canary' AND event_id = '<id>'` (clickhouse-client).
2. Its trace: the canary sends `x-ep-trace: 1`. Tempo `{ span.ep.event_id = "<id>" }` shows ingest's
   `events.raw publish` and whether a `events.raw process` span exists in sink-clickhouse (consumed) and a
   `events_raw flush` linked to it (written).
3. Lag of the raw sink: `scripts/lag.sh` (compose), `make k8s-status` (k8s); sink errors in its log.
4. Kafka: `kafka-topics --describe --under-replicated-partitions`; broker restarts; the audit of the pipeline
   (`make audit`, Stage 2) reconciles Kafka against ClickHouse for the time range.

## Mitigation

- Late (the sink behind): treat as [freshness](freshness.md); the event arrives, nothing to recover.
- Really lost: freeze deploys, keep the evidence (do not restart the sink or brokers more than needed: logs and offsets
  are the evidence), find the time range with `make audit`, and identify affected tenants from `events_raw` gaps.
  Replay from Kafka if the records are still within retention (`tools/processor-reset`, the replay runbooks).

## Escalation

Immediately to the service owner: a lost acknowledged event is a postmortem, always.

## Verification

`ep_canary_lost_total` stops increasing for 30 minutes; `make audit` reconciles for the affected range.

## Related

[delivery-guarantees](../delivery-guarantees.md), [freshness](freshness.md), [clickhouse-sink-lag](clickhouse-sink-lag.md), [slo.md](../slo.md).
