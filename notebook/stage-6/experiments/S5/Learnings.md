# S5 Learnings: modulo hashing, consistent hashing, rendezvous hashing

Sharding means splitting keys (tenants, here) over several nodes so that every client finds the node for a key
without asking anyone: it computes it from the key and the node list. The question is what happens when the node
list changes. Every key whose node changes has to be moved (its data copied, its cache entries rebuilt), and during
the move it is in two places or in none. A good scheme moves as few keys as possible: only the ones the change makes
necessary.

The same key under three schemes, step by step:

1. **Modulo:** `node = list[hash(key) % N]`. With 3 nodes, hash 22 goes to node 1 (22 % 3). Add a 4th node: 22 % 4 =
   2, node 2. The key moved between two nodes that were both there before.
2. **Hash ring:** every node is put on a circle of 2^32 positions at `hash(node name)`; a key goes to the first node
   clockwise from `hash(key)`. A new node takes over only the arc just counter-clockwise of its point: keys there
   move to it, every other key stays.
3. **Rendezvous:** every node scores the key, `score = f(hash(key, node))`, and the highest score wins. A new node
   wins exactly the keys for which it scores higher than the current winner; for all other keys the old winner is
   still the highest.

See also: `docs/hashring.md` (the EventPulse ring, its modulo worked example and measured tables),
`packages/hashring`, `tools/ring-bench`, [S6](../S6/) (virtual nodes and weights). Hypothesis and predictions:
[Explanation.md](Explanation.md).

## Concepts

**Why modulo moves almost everything.** A key stays when `h % N == h % (N+1)`. Looking at `h` modulo `N(N+1)` (the
pattern repeats), that happens only for `h % (N(N+1)) < N`: N values out of N(N+1). So 1/(N+1) of the keys stay and
N/(N+1) move: 2/3 for 2 -> 3, 3/4 for 3 -> 4, 9/10 for 9 -> 10. The bigger the cluster, the worse a single change is.
The same for removing a node: the list gets shorter and every index shifts.

**The minimum that must move.** After adding a node it should own about 1/(N+1) of the keys; those keys have to
come from somewhere, so 1/(N+1) is the least any balanced scheme can move. For removal, the leaving node's keys
(about 1/N) must move. Everything above that is a move nothing required: a key travelling from one node that stays
to another node that was already there. Modulo makes 3/4 of the keys move for 3 -> 4, of which only 1/4 go to the new
node: two thirds of its moves are of that unnecessary kind.

**Consistent hashing.** The ring (Karger et al., 1997) is "consistent" because a change in the node set changes only
the keys of the arc next to the changed node: adding a node moves only keys to it, removing one moves only its keys
(to its clockwise neighbour). The expected fraction moved is 1/(N+1), the minimum. Lookup = hash the key + binary
search over the sorted points: O(log points).

**Virtual nodes.** With one point per node the arcs have random lengths: one node may own 50% and another 10%, and a
new node takes keys from exactly one neighbour (the one whose arc its point lands in), so one node carries the whole
move. With many points per node (256 in EventPulse) every node owns many small arcs, the shares average out (max/avg
about 1.1), and a new node takes a little from every old node. That is S6's topic; S5 keeps 1 and 256 to show the
difference in movement.

**Rendezvous (highest random weight) hashing.** Every node scores every key; the best score wins. Adding a node moves
exactly the keys it now wins (expected 1/(N+1), taken from every node evenly); removing one moves only its keys, each
to its second-best node. No virtual nodes needed and balance is excellent, but a lookup computes N hashes: O(N) per
key, fine for a handful of nodes, too slow for thousands.

**The node list order matters for modulo, not for the others.** Modulo uses the position in a list, so removing
`node-1` from the middle shifts `node-2` and `node-3` to new positions. The ring and rendezvous only use node names.

**Determinism.** All three are pure functions of (key, node set): every client that has the same node set computes
the same owner, no coordination per key. That is why EventPulse versions the membership (epoch + fingerprint): two
routers with different node sets would send the same key to different nodes.

**Hash quality.** All schemes assume the hash spreads keys evenly. Sequential tenant ids (`t_0000001`,
`t_0000002`) differ only in their last characters; murmur3 mixes every input bit into every output bit, so they
spread like random UUIDs. A weak hash (a character sum) would put most of them on one node.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| fraction moved on add N -> N+1 | about 1/(N+1) | about N/(N+1) = modulo-like placement |
| moved / minimum | about 1 | about 3 for 3 -> 4 = keys moving between unchanged nodes |
| unnecessary share of moves | 0 | high = the scheme reshuffles nodes that did not change |
| givers on add | every old node, about evenly | one node = no virtual nodes: one node carries the whole move |
| max / avg owned keys | under about 1.1 | 1.5-2+ = arcs of random length (too few points) |
| lookup ns growing with N | | rendezvous: N hashes per key |
| tenant ids vs UUIDs differ | they should not | a weak hash on structured keys |

## Pitfalls

- **"Modulo is fine, we rarely add nodes."** One change moves 75-90% of the keys at once: every cache cold, every
  tenant migrating at the same moment.
- **Thinking the ring alone gives balance.** Without virtual nodes it moves few keys but owns very unequal shares and
  puts the whole move on one neighbour.
- **Removing a node from the middle of a modulo list.** It shifts every later node's index; appending and removing
  only the last node does not help either (the divisor still changes).
- **Comparing against theory with too few keys.** With 1M keys the sampling noise of a fraction is about 0.0004; with
  1000 keys it is 0.014, enough to make a scheme look better or worse than it is.
- **Rendezvous with many nodes.** O(N) per lookup; fine for 4 Postgres shards, not for a 1000-node cache cluster
  (there: a ring, or rendezvous over groups).
- **Forgetting the moved keys are real work.** The fraction is the start: every moved tenant is a migration (S6-F6
  in EventPulse: copy, catch up, cut over).
