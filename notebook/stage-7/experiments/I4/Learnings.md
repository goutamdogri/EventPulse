# I4 Learnings: when two parts of the system cannot talk at all

A network partition means two parts of a system can't reach each other, while both keep running. It is different from a crash (I1) and from slowness (I3). Each side is healthy on its own, so each side's **failure policy** decides what happens: what it answers, what it keeps in memory, what it retries, and what it does once the link is back. I4 cuts two kinds of links. One is on the request path (ingest-api ↔ Kafka), where clients are waiting. The others are behind Kafka (processor and rule-engine ↔ Postgres), where nobody is waiting and the work can pile up instead.

1. The link is cut, and every packet between the two sides is dropped or refused.
2. The side that wanted to send notices, either at once (refused) or only after a timeout (dropped).
3. Its policy acts:
   - a breaker opens, or a bounded queue fills and rejects;
   - a readiness probe fails and the pod leaves its Service;
   - a consumer stops making progress and its lag grows;
   - or it keeps working and retries the failed part later.
4. Clients see fast errors, slow errors or nothing, depending on the side.
5. The link heals. Clients reconnect (after their backoff), probes pass, queues drain, the backlog is processed. Anything that was sent twice shows up as a duplicate.

See also: [I3 Learnings](../I3/Learnings.md) (timeouts, breakers, fail-open, bounded queues) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**iptables DROP vs REJECT.** iptables rules decide what happens to each packet.
- **DROP** throws the packet away silently. The sender gets no answer and waits until its own timeout, with TCP retransmitting in the meantime. This is what a real partition usually looks like: a dead switch, a security group, a broken route.
- **REJECT** answers with an error (ICMP "port unreachable" or a TCP reset), so the sender fails in milliseconds.

The same cut can therefore turn into slow failures or fast ones, and the code has to handle both.

**Readiness vs liveness.**
- The **readiness** probe (`/readyz`, every 2 s, 3 failures) decides whether a pod gets traffic from its Service.
- The **liveness** probe (`/healthz`, every 10 s, 3 failures) decides whether the kubelet restarts the container.

ingest-api puts its Kafka health check into `/readyz` but nothing into `/healthz`. Without Kafka, the pods stop getting traffic but are not restarted. Restarting them wouldn't fix a network problem; it would only add cold starts.

**What Envoy does with no ready backend.** When every ingest-api pod is unready, the Service has no endpoints, so Envoy has nowhere to send the request. Envoy answers 503 ("no healthy upstream") itself, in a millisecond or so. Those requests never reach ingest-api, so ingest-api's own metrics don't count them.

**Server-side SLI blind spot.** The ingest-availability SLI counts responses in ingest-api (`http_server_requests_total`). If the failure happens in front of the server (Envoy answering for it), the server sees no traffic at all. Its error ratio is not high: it is undefined (0/0), and to a check that treats "no data" as fine, it looks healthy. That is why I4's steady state measures the error ratio at the edge, where all client requests are counted.

**The Kafka breaker and send timeout.** Each ingest-api pod sends one batch at a time.
- A batch that gets no ack within 5 s (`KAFKA_SEND_TIMEOUT_MS`) fails, and its requests get 503.
- After 3 failed batches in a row (`KAFKA_BREAKER_FAILURES`), the breaker opens: for 5 s (`KAFKA_BREAKER_COOLDOWN_MS`) new requests get 503 straight away, without queueing. Then one trial batch is sent.

With DROP, the first failures are slow (5 s each). With REJECT, they are almost instant.

**Bounded memory.** A partition is where unbounded queues kill services: requests keep arriving, nothing leaves, and memory grows until an OOM kill. ingest-api's queue is capped at 10 000 messages or 64 MB, the breaker stops queueing altogether, and unready pods stop getting new requests. All three should keep memory flat. The pod's limit is 384 Mi, and the run aborts at 90 %.

**Consumers and their side effects.** A consumer cut off from the database it writes to can behave in two ways:
- **Blocking (rule-engine).** Alert state and its own offsets are written in the same Postgres transaction for each batch. No Postgres means the batch can't finish and the consumer can't move on. Lag grows by the arrival rate, and nothing is lost, because Kafka keeps the messages.
- **Decoupled (processor).** Its window checkpoints are a background step. A failed checkpoint is retried on the next tick while consuming continues. Lag doesn't grow, but the checkpoint gets older, so a crash during the partition would replay more.

**Offsets stored with the data (exactly-once effects).** When a consumer writes its Kafka offset into the same database transaction as its results (`rule_engine_offsets`), a retried batch either finds its results already committed with the new offset, or nothing committed at all. Either way it doesn't apply the batch twice. That is why "duplicates after healing" should be 0 for rule-engine's alerts, even though Kafka delivery is at-least-once.

**Unacknowledged but stored.** If the cut drops only the reply, a batch can reach Kafka while the request times out with a 503. The client thinks the event failed, but it is stored. A client retry with the same event id is deduplicated (idempotency, the sink). Without a retry, the event is simply in ClickHouse once. Either way it is not a loss: a 503 never promised anything.

**Reconnect backoff.** After a failed connection, clients wait before trying again, and the wait grows each time (500 ms up to 10 s for ingest-api's producer). So after the heal, recovery can take up to one maximum backoff before the first successful connection. Then the readiness probe needs one success to put the pod back.

## Signals and what they mean

- **Edge responses by class.** The client's view of every request, including the ones Envoy answered itself. 2xx falling to 0 and 5xx rising to the full rate means the partition is fully visible to clients.
- **Edge vs server error ratio.** If they differ, the failure happened in front of the server. A server ratio with no data during the cut is the blind spot.
- **Ready replicas of ingest-api.** 0 means the readiness gate closed. How long that took after the cut shows how fast the health check plus probe react (a few seconds is good).
- **503 by reason, send errors by type.** Which policy answered, inside ingest-api, while it still got traffic: breaker open, queue full, ack timeout.
- **In flight.** With DROP, requests wait for the 5 s timeout, so in-flight jumps to about rate x 5 s for a moment. With REJECT it should barely move.
- **Memory working set.** It should stay flat. Growth during the cut means something keeps data it can't send.
- **Processor checkpoints by outcome.** `error` during the cut while events are still consumed means decoupled. No checkpoints and no consumption means blocked.
- **Consumer batch p99 and lag.** rule-engine blocked: batch time jumps to the query timeout (or the whole cut), and lag grows, then drains after the heal.
- **Alerts.** For the Kafka cut, an availability page is expected. A missing one means detection depends on a metric that can't see the failure.
- **Audit (lost, duplicates).** Lost must be 0. Duplicates show double writes after the heal.

## Pitfalls

- **"No data" looks green.** A steady-state or alert expression that only sees ingest-api's own counters goes quiet instead of red during a Kafka partition. Check the edge panel, not only the SLO.
- **DROP and REJECT are not the same experiment.** REJECT is the friendly case. Real partitions are mostly DROP, and that's where the waiting and the timeouts show up.
- **Both ingest pods are cut.** With only one pod cut, its readiness would send all traffic to the other and clients would see almost nothing. I4 cuts all of them on purpose, to test the failure policy, not the redundancy.
- **The 1 min rate window delays "recovered".** The edge error ratio stays high for up to a minute after the heal even if every new request succeeds. The time from heal to recovery includes that minute.
- **Alerts depend on history.** The fast-burn page needs both its 5 min and 1 h windows to be burning. How much other traffic the 1 h window holds (earlier runs, the canary) changes whether 3 min of failures is enough. Back-to-back runs make later pages less likely.
- **Partitions are both ways here.** The injector blocks both directions. A one-way partition, where replies get through but requests don't or the other way round, is harder for clients and is not tested.
- **The consumers' cut is only to PgBouncer.** The processor and rule-engine can still reach Kafka, so they keep their group membership and don't rebalance. A pod that also lost Kafka would leave the group after its session timeout.
