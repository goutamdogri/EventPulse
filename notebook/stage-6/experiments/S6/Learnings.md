# S6 Learnings: virtual nodes and weights on a hash ring

A hash ring puts every node at `hash(node name)` on a circle of 2^32 positions; a key belongs to the first node
clockwise from `hash(key)`. Each node owns the arc between its predecessor's point and its own. With one point per
node those arcs have random lengths, so the nodes own very different shares. Virtual nodes fix that: each node gets
V points (`hash("node-1#0")`, `hash("node-1#1")`, ...), owns V small arcs spread around the circle, and the sum of
many random arcs is close to its fair share.

How a lookup works in `packages/hashring`, step by step:

1. All points of all nodes are kept in one sorted `Uint32Array` (N x V entries), with a parallel array saying which
   node owns each point.
2. Hash the key with murmur3 (32 bits).
3. Binary search the sorted array for the first point >= the key's hash (wrap to the first point past the end).
4. The owner of that point owns the key.

Cost: one hash + log2(N x V) comparisons, and memory of about 12 bytes per point.

See also: `docs/hashring.md` (the vnode choice and the ring-bench tables), `packages/hashring/src/ring.ts`,
[S5 Learnings](../S5/Learnings.md) (why a ring at all). Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Why one point per node is unbalanced.** N random points cut the circle into N arcs. Their lengths follow (nearly)
an exponential distribution: the longest of N arcs is about ln(N)/N of the circle, ln(N) times the fair share. With 4
nodes one may own 40-50% of the keys and another under 10%.

**Why more points help, and slowly.** A node with V points owns the sum of V arcs of average length 1/(NV). The
relative spread of a sum of V independent arcs shrinks like 1/sqrt(V): 16 points about 25%, 256 about 6%, 4096 about
1.5%. To halve the imbalance you need four times the points. That is the diminishing return.

**Max/avg vs stddev/avg.** Stddev/avg (coefficient of variation) is the typical deviation of a node's load; max/avg is
what hurts in practice: the busiest node sets the capacity of the whole cluster (it fills up or saturates first). The
max grows a little with the number of nodes (more chances for one to be heavy).

**The price of points.** Memory: N x V x 12 bytes (40,960 points for 10 nodes x 4096 = 480 KB, trivial). Lookup:
log2 of the point count steps, each a probable cache miss once the array is bigger than the L1 cache (48 KB here =
12,288 point hashes). Build: hash and sort all points: done again on every router on every membership change.

**Virtual nodes also spread movement.** When a node joins it takes over the arc before each of its points. With one
point, all its keys come from one neighbour; with many points, from every old node in proportion. The same on
removal: the leaving node's keys go to many nodes, not one. That matters for migrations: one donor node doing all the
copying vs all nodes sharing it.

**Weights.** A node with weight W gets `round(V x W)` points, so about W times the keys of a weight-1 node: useful
when nodes have different capacity. The share is only as accurate as the point count allows: with V = 1, weight 0.5
rounds to 1 point (the same as weight 1) and weight 2 to 2 points that land anywhere. Points are `hash(id#i)` for
i = 0..n-1, so raising a weight keeps the old points and adds new ones: only keys in the new arcs move, all to that
node.

**Rendezvous weighting.** Highest-random-weight with `score = -w / ln(u)` gives each node exactly a w / sum(w) share
in expectation, without points; but a lookup costs N hashes.

**Choosing V.** Enough points that the heaviest node is within the headroom you plan for (EventPulse: max/avg < 1.2
for N = 2..10 -> 256), not more: memory and build time grow linearly, lookup time grows slowly but does grow, and the
balance gain past a few hundred is small.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| max/avg keys per node | about 1.1 or less | 1.5+ = too few points, one node carries far more |
| stddev/avg | about 1/sqrt(V) | much more = a weak hash (points or keys clustered) |
| givers when a node joins | every old node about evenly | one node = too few points |
| weighted share / expected | about 1.0 | off by more than 10% = too few points for that weight |
| lookup ns growing fast with V | | the point array outgrew a cache level |
| build ms | well under a membership change's budget | large V x many nodes rebuilt on every router |

## Pitfalls

- **Using a ring without virtual nodes.** Consistent, but badly balanced, and every move hits one neighbour.
- **"More vnodes is always better."** Past a few hundred, each 4x of memory and build time buys half the imbalance.
- **Measuring balance with too few keys.** With 10k keys a node's count already varies by about 2% from sampling
  alone; the ring's imbalance at 1024+ vnodes is smaller than that.
- **Fractional weights with few points.** `round(V x W)` with small V: weight 0.5 or 1.5 is not what you get.
- **Changing V on a live cluster.** All points change: it moves keys like a new ring. V is part of the membership
  (EventPulse stores `vnodesPerWeight` in it and in the fingerprint).
- **A weak hash for point labels.** `node-1#0`, `node-1#1` differ in one byte; a hash with weak avalanche (FNV)
  keeps those points close together and the ring stays unbalanced however many there are (`docs/hashring.md`).
