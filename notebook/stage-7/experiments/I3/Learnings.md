# I3 Learnings: when a dependency is slow instead of down

Most outages in distributed systems are not clean crashes. They are "gray failures": a dependency still answers, just slowly or not every time. The service calling it then has to decide how long to wait. Wait forever, and its own requests pile up until it falls over too, so slowness becomes an outage. Give up quickly, and it can fail fast or fall back to something else. I3 slows down three links on purpose to see what each one does:

1. A request reaches ingest-api (or a message reaches rule-engine).
2. The service calls a dependency: Kafka to store the event, Redis to check the idempotency key, Postgres through PgBouncer to write alert state.
3. The network to that dependency now adds 50 ms or 200 ms to every packet the service sends, or drops 1 % of them.
4. One of three things happens:
   - The call is slower and the request waits: latency grows by about the delay.
   - The call passes a timeout and fails: the service either errors, or falls back (fail-open) and keeps going.
   - Waiting requests pile up behind a limit (one batch in flight, a bounded queue): latency grows by more than the delay, and if the limit is reached, requests are rejected.
5. When the fault is removed, the queues drain and everything goes back to normal, unless something got stuck.

See also: [I1 Learnings](../I1/Learnings.md) (acknowledged requests, steady state, MTTR) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**tc and netem.** `tc` (traffic control) configures the queueing disciplines (qdiscs) on a network interface. `netem` is a qdisc that emulates a bad network: it can add delay (with jitter), drop packets, duplicate or reorder them. It works on **egress**, the packets leaving the interface. Inside the source pod that means the requests it sends are delayed, while the replies coming back are not. A `prio` qdisc with `u32` filters on the destination IP sends only the traffic to the chosen dependency through netem, so everything else (other services, DNS, metrics scrapes) is untouched.

**Delay vs round trip.** A request-response call costs at least one round trip. With the delay on one direction only, each call gets one extra delay, not two. A call that needs several round trips (a TCP handshake on a new connection, a transaction of several statements) pays the delay once per round trip.

**Packet loss and TCP retransmission.** TCP hides a lost packet by sending it again. The sender waits for the retransmission timeout (RTO) first, which on Linux is at least 200 ms, even when the normal round trip is under a millisecond (as inside one cluster). So 1 % loss doesn't cost 1 % more time on average. It costs nothing on 99 % of calls and 200 ms or more on the unlucky ones. Loss hits the tail (p99), not the median.

**Timeouts.** A timeout is the most a caller is willing to wait. EventPulse's matter here:
- The Redis command timeout is 50 ms (`REDIS_COMMAND_TIMEOUT_MS`).
- A Kafka batch send times out after 5 s (`KAFKA_SEND_TIMEOUT_MS`), and a request gives up waiting for its batch's ack after 30 s (`KAFKA_ACK_TIMEOUT_MS`).
- A dependency slower than its timeout looks like a dead dependency. One slower than the caller's budget but faster than the timeout is the dangerous zone: every call succeeds, slowly, and nothing trips.

**Circuit breaker.** After N failures in a row (5 for idempotency), the breaker "opens": calls are not even tried for a cooldown (2 s), and the fallback is used straight away. After the cooldown, one trial call (half-open) decides whether to close it again. So a dependency that is reliably too slow costs one timeout per cooldown, not one per request.

**Fail-open vs fail-closed.** What a feature does when its dependency is unavailable:
- Idempotency is `open`: the request is accepted without the duplicate check. Availability is kept, but a client retry during the outage could create a duplicate.
- Rate limiting is `local`: each pod enforces its own share instead of the shared Redis counter.
- Fail-closed would answer 503 instead.

**One batch in flight and queueing.** Each ingest-api pod sends at most one Kafka batch at a time (`BATCH_MAX_IN_FLIGHT = 1`, which keeps the order). Requests that arrive while a batch is in flight wait for it to finish, and then go out in the next batch. With a send time S, a request waits between 0 and S for the current batch, plus S for its own. So latency is between S and 2S, and the p99 is close to 2S. A slower link also makes batches bigger (more requests arrive per S), which is why throughput holds up: 500 messages per batch / 0.2 s = 2 500 per second per pod, far above the 150/s each pod gets.

**Little's law.** In a stable system, the number of requests in progress = arrival rate x time each one spends inside. 300 requests/s x 0.4 s = 120 requests in flight. If latency goes up and the rate stays the same, in-flight grows in proportion. If in-flight keeps growing without settling, the system is not stable: requests arrive faster than they finish.

**Bounded queues.** A queue with a maximum size (the batcher: 10 000 messages or 64 MB) turns "too much waiting" into fast rejections (503) instead of unbounded memory and latency. A bound that is never reached costs nothing.

**Consumer capacity vs arrival rate.** A consumer only falls behind (lag grows) if processing a batch takes longer than the time it takes that many messages to arrive. Extra Postgres round trips make each rule-engine batch slower, but if aggregates.out only brings a few messages per second, there is plenty of slack and lag stays near 0. The slowness is real, but it is absorbed.

**Latency SLO.** `ingest-latency`: 99 % of POST /v1/events answered within 50 ms. A fault that adds 50 ms or more to the Kafka path makes nearly every request "bad" for this SLO while it lasts, even though none of them fails. The error budget used is recorded for both availability and latency.

**Burn-rate alert windows.** A fast-burn page needs the budget to burn 14.4 times too fast over both a long window (1 h) and a short one (5 min). Burning 14.4 x 1 % = 14.4 % bad over 1 h means about 8.6 min of completely bad traffic. A 3 min fault can max out the short window but not the long one, so it should not page.

## Signals and what they mean

- **Ingest p50 / p99.** A delay on the request path moves both. Loss moves mostly the p99. A timeout plus fallback moves neither much.
- **Latency SLI (share under 50 ms).** Drops towards 0 as soon as the added time passes about 50 ms minus the normal latency.
- **Kafka send p99 (per batch).** The raw cost of one produce: normal time + delay. The ingest p99 minus this is the queueing behind the batch in flight.
- **Batcher queue wait.** Time a message waits before its batch is sent: the queueing part directly.
- **503 by reason, rejections by reason (counters, as rates).** Bounds and breakers acting. 0 means slowness never reached a limit.
- **Idempotency outcomes (counter by result).** `new` normally. `fail_open` means the check was skipped because Redis didn't answer in time (or the breaker was open). The share of fail_open shows whether Redis was "slow" or effectively "down" for ingest.
- **Redis errors and command duration p99.** Timeouts per second, and how long the commands that did finish took. A p99 close to 50 ms means commands are succeeding just under the timeout: the gray zone.
- **Consumer batch p99 by service.** The rule-engine line is the Postgres link's signal.
- **Consumer lag.** Only moves if the slowness costs more capacity than the slack.
- **In flight.** Should settle at rate x latency. Growth without settling means trouble.
- **k6 status and latency (summary, per run).** The client view of the whole run, fault and non-fault minutes together. So a run's k6 p99 mixes 2 normal minutes with 3 faulty ones (3 of 5 minutes is more than 1 %, so the p99 still reflects the fault).

## Pitfalls

- **netem only delays one direction.** A 200 ms delay is not "200 ms more RTT for everything": it is 200 ms on what the source sends. Calls that make several round trips pay it several times. That includes connection setup: a client that reconnects pays the handshake again.
- **Jitter reorders packets.** With jitter, netem can reorder packets, which TCP treats as possible loss. A delay with jitter is a bit worse than the same delay without it.
- **Rates need a minute.** The `[1m]` rates and quantiles only show purely faulty traffic about 60 s after the fault starts, and normal traffic about 60 s after it ends. That's why the summary's fault window starts 60 s after the injection.
- **The fault covers both ingest pods.** With only one pod slowed, Envoy would spread load and the average would hide it. Both pods get the fault, so the client sees it.
- **The Postgres link is the rule-engine's, not ingest's.** Ingest reads Postgres only for API keys, behind a 30 s cache, so a slow Postgres barely touches it. The Postgres cells look at rule-engine batches and lag instead.
- **Ephemeral containers stay on the pod.** They can't be removed, only stopped. A long series of runs adds one per run to each ingest-api pod until the pods are replaced. They don't change behaviour, but they clutter `kubectl describe`.
- **The k3d network is not a real network.** Pod-to-pod traffic here crosses a Docker bridge on one machine with sub-millisecond RTT. netem adds the only real latency, so baseline numbers are much lower than in the cloud, where the cross-AZ round trip is ~1 ms.
