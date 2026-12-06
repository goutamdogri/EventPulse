# Runbook: Kafka brokers down (S7-F9)

Alert: `KafkaBrokersDown` (page, `cause=data-plane`): fewer than 2 brokers in the cluster (`kafka_brokers` from
kafka-exporter). With `min.insync.replicas=2` no `acks=all` write succeeds. It inhibits the SLO burn-rate pages and the
canary page it causes (one page that names the cause).

## Symptoms

- ingest-api answers 503 `kafka_unavailable`; consumers stall; the canary's sends are rejected.
- `kafka_brokers < 2`.

## Impact

No event is accepted: producers retry until the brokers are back. Acknowledged events are safe (they were written to
at least 2 replicas before the 202).

## Likely causes

1. Broker pods / containers down: node lost, OOM, disk full.
2. KRaft quorum lost (2 of 3 controllers down): the brokers cannot elect leaders.
3. In k8s: Strimzi rolling the brokers (a config change) while one was already down.

## Diagnosis steps

1. compose: `docker ps -a --filter name=ep-kafka`, `docker logs --tail 100 ep-kafka1`.
2. k8s: `kubectl --context k3d-eventpulse -n ep-data get pods -l strimzi.io/kind=Kafka`,
   `kubectl -n ep-data describe pod eventpulse-combined-0` (events: OOMKilled, volume), `kubectl -n ep-data get kafka eventpulse -o yaml` (status conditions).
3. Disk: `df -h` on the node / `kubectl -n ep-data exec eventpulse-combined-0 -- df -h /var/lib/kafka`.

## Mitigation

- Start the stopped brokers (compose `docker start ep-kafka2`; k8s: the StatefulSet / StrimziPodSet restarts them;
  delete a stuck pod). A broker returns on its own volume and catches up.
- Disk full: raise retention pressure temporarily (`retention.ms` of the biggest topic) or grow the volume.
- Never enable unclean leader election to get writes back: it trades acknowledged events for availability.

## Escalation

On-call engineer; the platform owner if a broker volume is lost (data restore).

## Verification

`kafka_brokers` = 3, no under-replicated partitions (`make k8s-data-health`), ingest 202s again, consumer lag draining.

## Related

[ingest-availability](ingest-availability.md), [acknowledged-event-lost](acknowledged-event-lost.md),
[ADR 0028](../adr/0028-stateful-systems-on-kubernetes.md).
