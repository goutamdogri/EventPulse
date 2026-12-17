# S13 Learnings: fan-out and the tail

Most EventPulse requests touch one tenant, so they touch one shard. A few do not. An admin listing of all tenants or
all alerts has to ask every shard and merge the answers: a **scatter-gather**. `ShardRouter.scatter` sends the
query to every active shard in parallel, with a per-shard timeout. In mode `partial` it returns what arrived,
marked `partial`. In mode `all-or-error` it fails if any shard is missing.

See also: `docs/sharding-strategy.md` (scatter-gather rules), ADR `docs/adr/0024-shard-directory-and-placement.md`,
step 5c of `docs/plans/stage-6-server-build-plan.md`, and the `ScatterGatherPartial` alert. Hypothesis and
predictions: [Explanation.md](Explanation.md).

## Concepts

**A gather is as slow as its slowest part.** The gather latency is the maximum of N shard latencies. If any one
shard is slow, the whole request is slow. Adding fast shards never makes it faster.

**Rare slowness becomes common.** Say each shard is slow on a fraction p of its queries. A gather over N shards is
slow when at least one part is: 1 - (1 - p)^N, which is about N × p for small p. With p = 0.5 %:

| N | gathers that are slow |
| --- | --- |
| 1 | 0.5 % |
| 2 | 1.0 % |
| 3 | 1.5 % |
| 4 | 2.0 % |
| 100 | 39 % |

So the p99 of a fan-out is roughly the p(1 - 0.01/N) of one shard: a deeper and deeper point of each shard's tail.
That is the "tail at scale" effect, and why fan-out gets more fragile as shards grow.

**Timeouts trade completeness for latency.** A per-shard timeout caps the gather at about the timeout. A slow
shard then means one of two things:
- **partial**: answer without that shard's rows, and say so;
- **all-or-error**: fail the request.

Either way the slowness turns into a correctness or availability question, and the caller has to handle it. If a
shard is often near the timeout, a fixed fraction of requests is affected.

**Why cross-shard queries are avoided.** Per-tenant work stays on one shard: no fan-out. The analytics, which
really do cross tenants, run in ClickHouse: one system built for scans, fed by Kafka, not N Postgres shards
queried live. Scatter-gather is kept for rare admin listings, with timeouts and a partial flag.

**Mitigations not built here.**
- Hedged requests: send a second copy after the p95, take the first answer.
- Replicas to hedge to.
- Smaller fan-out: route by an index of which shards hold matches.
- Precomputed views.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| gather p99 vs the worst shard's p99 | gather ≈ worst shard | gather >> worst = the router or event loop adds time |
| per-shard p99, one above the rest | all similar | one high = a slow shard; every gather pays for it |
| `ep_scatter_partial_total` | 0 | > 0 = a shard timed out: results incomplete (alert `ScatterGatherPartial`) |
| shard parts with result `error` | 0 | a shard down or unreachable |

## Pitfalls

- **Averages hide it.** Mean gather latency barely moves when 2 % of gathers are slow. Only the p99 shows it.
- **Benchmarking with one shard.** A single-shard test shows the shard's p99, not the fan-out's. It always gets
  worse with N.
- **Timeout without a partial flag.** Silently dropping a slow shard's rows makes results wrong with no sign.
- **Timed-out queries still run.** The shard keeps executing after the caller gave up, and the connection stays
  busy. Under load, timeouts can fill the pool.
- **Reading this as capacity.** One machine, all shards on the same host: the numbers are relative (how the tail
  grows with N), not how fast a real cluster is.
