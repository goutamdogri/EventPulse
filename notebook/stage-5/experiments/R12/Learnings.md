# R12 Learnings: clocks, shared limiter state and one time source

A rate limiter is a function of time. A token bucket refills by `rate × (now − last update)`; a fixed window picks its
counter by `floor(now / window)`; a sliding log forgets entries older than `now − window`. With several ingest nodes
sharing one bucket in Redis, every node writes timestamps into the same state. If each node used its own clock, and
one clock were off, the nodes would disagree about what time it is, and the shared state would be read and written
with two different "nows".

EventPulse avoids that by design (build plan, "Time in limiters"): every Lua script reads **Redis `TIME`**, so the
only clock that matters is Redis' own. An optional `now_ms` argument exists only in the scripts' **test variant**,
which tests use to replay exact times. R12 adds an experiment-only switch, `LIMITER_CLOCK=app`, that makes the nodes
pass their own (optionally skewed) time through that test variant, to show what would happen without one time source.

See also: [R1](../R1/) (the four algorithms and their accuracy), [R5](../R5/Learnings.md) (two nodes sharing one hot
tenant), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Clock skew

Two machines' clocks never agree exactly. NTP keeps them within a few milliseconds on a good network, but a VM pause,
a broken NTP setup or a container with a stale clock can be off by seconds. Skew is a constant offset; drift is the
offset changing over time. R12 uses a constant offset on one node.

### One time source for shared state

When several writers update one piece of time-based state, they must all use the same clock, or the state mixes
times from different clocks. Making the store the clock (Redis `TIME` inside the atomic script) gives one time source
for free: the check and the update happen in one place, at one time. It costs nothing extra, because the script is
already one round trip. Redis 5 and later replicate a script's effects rather than the script itself, so reading
`TIME` inside it is allowed.

### What skew does to each algorithm

Node B ahead of node A by S ms, both sharing a key:
- **Token bucket.** The last-update timestamp is mostly written by B, in the future from A's point of view. The script
  clamps "time went back" to no refill, so A's calls never refill the bucket. B's calls refill everything that
  accumulated and take the tokens first. A gets almost nothing, while the total stays right. Without the clamp, A would
  compute a negative elapsed time and could drive the bucket negative.
- **Fixed window.** B enters each new window S ms early, alone, and spends that window's budget before A gets there.
  If B's share of the offered rate can use up the limit within S ms, A gets nothing.
- **Sliding log.** B forgets A's old entries early, and A counts B's entries as being in the future. The ahead node
  wins again.
- **Total admitted.** As long as S is smaller than a window and keys do not expire, every window and every token is
  still used only once, so the total stays at the limit. Skew moves the budget from one node to the other rather than
  creating more. With larger skews (past a key's TTL) a window algorithm can admit more in total, because the late node
  finds the key expired and starts fresh.

### Why "per node" matters

A tenant's requests go to whichever node the load balancer picks. If one node rejects almost all of them while the
other admits them, the tenant gets its total but its clients see 429s depending on which node they hit, and the limit
looks random.

## Signals and what they mean

- **Admitted per node** (`ok_a_s`, `ok_b_s`; panel 1.1): the disagreement. They should be equal under `redis` whatever
  the skew.
- **B's share**: 0.5 means fair, near 1.0 means the ahead node wins everything.
- **Admitted in total vs the ideal** (`acc_err_pct`; panel 1.2): over-admission. Near 0 % means skew only redistributed
  the budget.
- **Clock gauge** (`ep_ratelimit_clock_skew_ms`): proof of which variant a run used.
- **Fallbacks**: must be 0. Otherwise the local fallback, not the shared bucket, made the decisions.

## Pitfalls

- **The skew is emulated in the limiter only.** The node's real clock is not changed (that would need root or
  libfaketime, and would also affect logs, TLS and Kafka timestamps). That is the part of the clock the hypothesis is
  about.
- **The test variant keeps keys an hour longer** (so test time can differ from wall time). With larger skews this
  matters: a production TTL would let keys expire and change the totals. R12 stays at skews below one window.
- **Strict alternation.** k6 sends A, B, A, B. A real load balancer is less regular, which blurs the effect but does
  not change its direction.
- **Delete the keys between runs.** A timestamp written by a skewed node in one run would otherwise affect the start
  of the next run.
