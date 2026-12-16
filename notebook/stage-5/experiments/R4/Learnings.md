# R4 Learnings: hot-path dependencies, timeout budgets and Little's Law

A **hot-path dependency** is something every request waits for before it can be answered. Since Stage 5, every
ingest request waits for Redis three times in a row: the rate limiter, then the idempotency check before the event
goes to Kafka, then marking the key as done after Kafka's acknowledgement. Whatever Redis costs, every request pays,
three times. The question is what happens when Redis gets slow rather than going down. A dead Redis fails fast. A
slow one makes everyone wait, and waiting requests pile up.

How a slow dependency turns into an outage, step by step:

1. Redis answers L ms later than usual. Each request waits about 3 x L ms longer.
2. The clients keep sending at the same rate (they do not know the API is slow), so more requests are inside the
   server at the same time. Little's Law says how many: rate x time per request.
3. Each waiting request holds memory: its socket, its parsed headers, its promises. With no limit on waiting, the
   number grows with L, and without any bound if Redis never answers.
4. Something gives: the client times out and retries (more load), the server hits a connection or memory limit, or a
   guard starts refusing. From outside, all of these look like an outage, caused by a dependency that never actually
   failed.
5. A **timeout budget** cuts step 1 short: wait at most B ms, then do something else (a fallback). A **breaker**
   stops waiting altogether after a few failures, so the budget is not paid on every request.

See also: [R3 Learnings](../R3/Learnings.md) (failure policies, breakers), [ADR 0016](../../../../docs/adr/0016-limiter-failure-policy.md),
and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Little's Law

For any stable system: **N = λ x W**. N is the average number of items inside, λ is the arrival rate, and W is the
average time each item spends inside. It holds whatever the distribution of arrivals or service times. Example: 200
requests/s that each take 10 ms means 2 in flight on average. If each takes 1.5 s, it means 300 in flight. The law
lets me check two measurements against each other: the server's in-flight gauge should equal the client's rate times
its mean latency. It also turns a latency into a resource count: connections, memory, worker slots.

### Open vs closed load

In an **open** model, requests arrive at a fixed rate whatever the response time (real users, many independent
clients). In a **closed** model, a fixed number of clients each wait for an answer before sending again. A closed
model hides a slow server: the clients simply send less. An open model shows the pile-up. k6's
`constant-arrival-rate` is open, so a slower API means more requests in flight, not fewer requests.

### Sequential round trips add up

If a request makes k calls one after the other, an extra delay L on each call adds about k x L to the request. It
does not add max(L) or L once. Here k = 3 (limiter, idempotency begin, idempotency complete). Calls made in parallel
would add only L once, but these cannot be parallel: each depends on the one before.

### Timeout budget

The longest a caller waits for one call. It should be a small multiple of the normal p99 (the limiter: normal 0.2-0.5
ms, budget 5 ms). Too tight, and normal jitter trips it and causes false fallbacks. Too loose, and a slow dependency
can hold a request for the whole budget. The budget bounds the extra latency per call to B, and the in-flight count
to about λ x (W0 + k x B).

### Fallback per dependency

A timeout is only useful if there is something to do afterwards. The limiter falls back to a local bucket (with
`local`), and the idempotency store fails open (accepts without the duplicate check). Each fallback trades something
away: exactness of the limit, or duplicate protection. The trade has to be acceptable for the budget to make sense.

### Circuit breaker against a slow dependency

Against a dead dependency, a breaker saves the timeout. Against a slow one it does something more. After a few calls
hit the budget, it stops calling, and requests return to their normal speed even though the dependency is still slow.
The odd result is that a mildly slow Redis (just under the budget) can hurt more than a very slow one. The mild delay
is paid on every request, while the large delay trips the breaker and is not paid at all.

### Missing timeout = unbounded waiting

With no timeout, a request waits as long as the dependency takes. If the dependency never answers (a blackhole: the
connection is open, but nothing comes back), the request waits forever. Every new request joins it, until something
outside stops them. Here that is the node guard (4096 in flight, then 503). A client timeout does not free anything
on the server: the server keeps waiting for requests the client gave up on.

### Blackhole vs refused connection

A refused or reset connection fails in microseconds. A blackhole (packets dropped, or a proxy that holds the data)
looks exactly like a very slow answer. The client cannot tell "slow" from "never" without a timeout. That is why the
blackhole is the worst case for a missing timeout.

## Signals and what they mean

- **Request latency p50/p99 per cell**: p50 shows the systematic added delay (3 x L if every request pays it). p99
  shows the stragglers: breaker probes, the first calls before a breaker opened.
- **In-flight gauge (instant)**: the server's N. Compared with λ x W from the client, it should match. A gauge far
  above the client's number means the server holds requests the client already gave up on.
- **k6 VUs in use**: the client's own N. It is bounded by maxVUs, after which k6 drops iterations.
- **Limiter RTT and idempotency latency per op**: the delay as each client sees it. Only successful calls are counted,
  so a series that disappears means every call is timing out.
- **Limit check duration**: the limiter's share of the request, bounded by the budget when there is one.
- **Breaker state and fallbacks by reason**: timeouts first, then breaker_open while the breaker skips Redis.
- **Idempotency fail_open**: requests accepted without a duplicate check, which is the cost of staying fast.
- **503 node shedding**: the last guard. It refuses new requests when 4096 are already in flight.
- **CPU and memory**: waiting costs memory, not CPU. A CPU rise during a slow-Redis cell would mean busy work (retries,
  reconnect loops), not waiting.

## Pitfalls

- **Latency toxic semantics.** Toxiproxy's latency toxic delays each chunk relative to when it arrived, so it adds
  delay without capping throughput. A toxic that delayed chunks one after another would also cap the commands per
  second, and every pipelined command would wait behind the previous one.
- **Downstream vs upstream.** The delay is applied to Redis' replies (downstream). Applying it in both directions
  would double the round trip.
- **Only the proxied clients are slowed.** The node's own cache Redis (redis-cache) and Postgres are not behind this
  proxy. Other services in the pipeline do not use the proxy either.
- **State carried between cells.** A node from the blackhole cell holds thousands of hung requests. It has to be
  restarted before anything else is measured on it.
- **Client timeouts hide server-side growth.** k6 stops waiting at 10 s, but the server does not. The client's error
  rate and the server's in-flight count tell different stories, and both are true.
- **Breaker timing inside a short cell.** A 40 s cell contains the breaker's opening and its probes. p99 includes
  them, so the first second of a cell can matter.
- **Duplicates during fail_open.** Accepted-without-dedup events are only a problem if a client retries during the
  window. This experiment does not retry, so it does not measure duplicates.
