# R14 Learnings: what clients do after a 429

A rate limiter only says "no". What happens next is decided by the **client**. A 429 that is answered with an
immediate retry is not load removed: it is load moved a few milliseconds later, plus one more request for the server
to refuse. The limiter keeps the tenant's *admitted* rate at its limit whatever the client does. But the *offered*
rate, which the server still has to receive, authenticate and refuse, depends entirely on the client's retry rule.

EventPulse's contract (`docs/api-contract.md`, S5-F3):
- a 429 carries `Retry-After` in seconds;
- the client waits that long plus a random jitter of up to 1 s;
- it retries at most a few times, with the same `event_id`, so a retry is never a duplicate;
- it never retries a 413.

The reference client is `loadtests/k6/lib/retry-after.js`. R14 measures what each part of that rule is worth.

See also: [R1](../R1/Learnings.md) (the limiter's own cost per decision) and [Explanation.md](Explanation.md) for the
hypothesis and predictions.

## Concepts

### Amplification

Amplification is requests sent ÷ events the client actually wanted to deliver. Without a limiter it is 1. Under
overload, with retries, it grows. If p is the chance that a request is refused and each event may be sent up to k
times, one event costs on average 1 + p + p² + … + p^(k-1) requests. With p near 1 that is close to k. **The retry cap
bounds the amplification.** Without a cap (retry until a deadline), the only limit is how fast the client and the
server can exchange 429s, which is thousands per second.

### Retry storms and metastable failure

A client that retries at once without a cap turns a short spike into a backlog of events that are all retrying. When
demand drops back under the limit, the spare capacity (here 200 − 150 = 50/s) drains that backlog very slowly. New
events arriving meanwhile get refused too and join it. The overload can then outlive its cause: the system stays bad
after the trigger is gone. This is called a **metastable failure**.

### Retry-After and jitter

`Retry-After` tells the client when trying again can succeed. Honoring it spreads the retries over seconds instead
of milliseconds. **Jitter** adds randomness so clients refused at the same moment do not all come back at the same
moment (a thundering herd). The herd matters most when many clients are refused together, such as after an outage
or a bucket reset. With refusals spread evenly over time, plain `Retry-After` already spreads the retries.

### The neighbor

Every retry costs the shared node CPU (HTTP parsing, auth cache lookup) and costs Redis one script call. A tenant
whose clients retry badly can slow down other tenants that are well inside their own limits. That is why the client
contract is part of tenant isolation, not just politeness.

## Signals and what they mean

- **Offered vs demand** (panel 1.1, `amplif`, `spike_req_s`): how much extra traffic the client behavior creates.
- **429s after the spike** (`recover_429`, `settle_s`, panel 1.2): how long the overload outlives the spike.
- **Delivered / gave up**: delivered is capped by the limit for every client. Giving up is the price of a cap, and
  it is honest: the client knows, and can store and resend later.
- **Neighbor p99** (panel 2.2): harm to others.
- **Node and Redis CPU**: the server's cost of saying no.
- **k6 cpu busy and dropped iterations**: if the load generator saturates, the `immediate` client's numbers are a
  lower bound.

## Pitfalls

- **Admitted rate does not show the problem.** It stays at the limit in every variant. Watch the offered rate and
  the 429s.
- **A cap trades delivery for safety.** Capped clients give events up during a long overload. A real SDK should
  queue them locally and resend later, not drop them.
- **The load generator is part of the system.** An `immediate` client loops as fast as k6 and the server allow, so
  its offered rate is set by whichever saturates first.
- **Retry-After is coarse.** It is in whole seconds, at least 1, even when the bucket refills in 5 ms. That is fine
  for a contract, but it means a perfectly obedient client always waits at least a second.
