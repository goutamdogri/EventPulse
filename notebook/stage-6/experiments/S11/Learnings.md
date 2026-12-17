# S11 Learnings: balancing keys vs balancing load

EventPulse puts each tenant on one Postgres shard. A new tenant goes where the hash ring over the active shards says,
unless an operator pinned it with an override (`tenant_override`, admin `PUT /v1/admin/tenants/:id/override`). The
ring is good at one thing: giving every shard about the same number of tenants. It knows nothing about how busy a
tenant is.

Real tenant sizes are heavy-tailed: a few tenants do most of the traffic, the rest do almost nothing. A Zipf
distribution is the usual model. Tenant number i (ranked by size) gets 1 / i^s of the load, normalised:
- s = 0 makes every tenant the same;
- s = 1 means the biggest of 120 tenants does about 19 % of the traffic.

See also:
- `docs/shard-directory.md` (placement vs override vs target);
- `docs/sharding-strategy.md` ("Hot tenants and skew");
- `docs/runbooks/skew.md`;
- the `ShardLoadSkewHigh` and `ShardKeyBalancedLoadImbalanced` alerts in `infra/compose/prometheus/rules/stage-6.yml`.

Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Key skew vs load skew.** Both are max / average over the shards. Key skew counts tenants, load skew counts
transactions. With 120 tenants on 3 shards the ring gives about 40 ± 5 each (key skew about 1.1), whatever the
sizes. Load skew is the sum of the weights of the tenants that landed together. With Zipf load it is decided by
where the few biggest tenants landed.

**The heaviest tenant sets a floor.** A shard holding a tenant with share w carries at least w. With 3 shards,
load skew ≥ 3w. For s = 1.2 the top tenant has about 27 % of the load, so skew ≥ 0.82. That is no problem here. But
with 10 shards the same tenant alone would make skew ≥ 2.7, and no placement could fix it. Then the tenant itself
has to be split, or get a shard of its own.

**Pinning is bin packing.** Putting weights into shards so the biggest sum is smallest is a bin-packing problem. A
greedy rule works well when only a few items are big: take the heaviest first, and put each on the least-loaded
shard. You only need to pin the big ones; the many small ones average out on the ring. The cost:
- every pin is state an operator owns;
- pins can go stale when tenants change size;
- a pin on an existing tenant means a migration (the tenant migrator moves the data).

**Hot shard identification.** The router counts every routing per shard (`ep_shard_route_total`). The rules divide
the busiest by the average (`ep:shard_load:skew`). `ShardKeyBalancedLoadImbalanced` fires when load skew > 1.5
while tenant skew < 1.2, the exact signature of this experiment. To name the tenant behind it, you need a per-tenant
view (the top tenants by routings), because the shard metric has no tenant label, on purpose (cardinality).

**More shards do not fix it.** Adding a shard spreads tenant counts thinner. The heavy tenant still sits on one
shard, so the skew from it gets relatively worse.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| tenant skew (`ep:shard_tenants:skew`) | < 1.2 | > 1.2 = the ring or the weights are off |
| load skew (`ep:shard_load:skew`) | < 1.5 | > 1.5 with tenant skew < 1.2 = heavy tenants, not the ring |
| p99 on the hot shard vs the others | about the same | higher = the hot shard is near its limit |
| pins | a handful, all documented | many, or old = stale manual placement |

## Pitfalls

- **Reading tenant counts as load.** A shard dashboard that shows tenants per shard looks perfectly balanced while
  one shard does most of the work.
- **Pinning everything.** Each pin is manual state. Pin only the few tenants whose weight matters (here ≥ 2 %); the
  ring handles the rest better than a person would.
- **Pinning by today's size.** Tenant sizes drift. A pin that balanced the load last month can be the cause of the
  next hot shard. Recheck pins when the skew alert fires.
- **Expecting a pin to move data.** An override changes where a tenant SHOULD be. A tenant already placed elsewhere
  keeps being served there until its migration finishes (`202` with a planned move).
- **Too few repeats.** One ring placement is one random draw. The skew of a single placement can be anywhere
  between about 1.2 and 1.9 at s = 1.2.
