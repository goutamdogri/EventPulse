# The hash ring (S6-F4)

`packages/hashring`: consistent hashing implemented in this repository, used by Stage 6 to choose a Redis node for a
limiter bucket or a cache key (step 5a) and the shard of a new tenant (step 5b). Numbers below are from
`tools/ring-bench` (`docs/generated/ring-bench.json`, 1M keys per key set; regenerate with
`pnpm --filter @eventpulse/ring-bench bench all`).

Realism: one process on one machine. Key counts and fractions are exact properties of the algorithms; lookup times are
relative between configurations, not capacity.

## Why not `hash(key) mod N`

With N nodes a key lives on node `h mod N`. Add a node and it lives on `h mod (N+1)`. It stays only if both are equal,
which happens for about 1 key in N+1 (the residues mod N and mod N+1 agree only when `h mod N(N+1)` is below N, a
fraction N / (N(N+1)) = 1/(N+1)). So **about N/(N+1) of the keys move**: 3 -> 4 nodes moves ~75 %, 9 -> 10 moves ~90 %.

A worked example with 3 -> 4 nodes and twelve consecutive key hashes:

| key hash h | h mod 3 | h mod 4 | moved? |
| --- | --- | --- | --- |
| 10 | 1 | 2 | yes |
| 11 | 2 | 3 | yes |
| 12 | 0 | 0 | no |
| 13 | 1 | 1 | no |
| 14 | 2 | 2 | no |
| 15 | 0 | 3 | yes |
| 16 | 1 | 0 | yes |
| 17 | 2 | 1 | yes |
| 18 | 0 | 2 | yes |
| 19 | 1 | 3 | yes |
| 20 | 2 | 0 | yes |
| 21 | 0 | 1 | yes |

3 of 12 consecutive hashes stay (h mod 12 < 3): 75 % move, and they move between the OLD nodes too (12 -> node 0 stays,
but 10 goes 1 -> 2, 11 goes 2 -> 3, 16 goes 1 -> 0 ...). For limiter buckets that means almost every tenant's bucket
resets at once; for a cache, almost every key goes cold at once.

Measured (`movement`, 1M keys):

| Change | ring (256 vnodes) | modulo | rendezvous |
| --- | --- | --- | --- |
| 3 -> 4 nodes, sequential tenant ids | **23.9 %**, all to the new node | 75.0 %, to every node | 25.1 %, all to the new node |
| 3 -> 4 nodes, random UUIDs | 24.0 % | 75.0 % | 24.9 % |
| 4 -> 3 (remove node-1), tenant ids | 26.7 %, all from node-1 | 75.0 %, from every node | 25.0 %, all from node-1 |

The ring's figure is not exactly 1/(N+1): the new node owns 23.9 % of the circle, not 25 % (the vnode sample);
more vnodes bring it closer (see the sweep).

## How the ring works

The 32-bit hash space is a circle. Each node owns `round(vnodesPerWeight x weight)` points (at least one): the
murmur3 hashes of `"<id>#0"`, `"<id>#1"`, ... A key goes to the first point at or after `murmur3(key)`, wrapping past
the top. Adding a node inserts its points: only the keys on the arcs just before them change owner, and they all go to
the new node. Removing one deletes its points: only its keys move, to the next points.

```ts
const ring = new HashRing();                 // 256 vnodes per unit of weight, murmur3
ring.add({ id: 'redis-rl-1' });
ring.add({ id: 'redis-rl-4', weight: 2 });   // twice the capacity: about twice the keys
ring.lookup('tenant-42');
```

- **Deterministic:** points are sorted by (hash, node id, vnode index), so the same membership gives the same lookups
  in any process, whatever the add order; two points with the same hash: the smaller node id wins.
- **Lookup:** one murmur3 of the key and a binary search over a sorted `Uint32Array`.
- **Why murmur3:** fast, non-cryptographic, strong avalanche: sequential ids spread uniformly. Implemented in
  `src/hash/murmur3.ts`, checked against 23 published vectors.

## Virtual nodes: how many

One point per node gives arcs of very different lengths: some node owns far more keys. More points average that out
(the load spread shrinks like 1/sqrt(points)), at the cost of memory and a slightly deeper binary search.

Measured (`vnode_sweep`, 1M sequential tenant ids):

| vnodes per weight | points (4 nodes) | max/avg (4 nodes) | stddev/avg | worst max/avg, N = 2..10 | lookup (hash + search) | memory (4 nodes) |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 4 | 2.22 | 0.88 | 3.04 | 64 ns | 48 B |
| 16 | 64 | 1.21 | 0.18 | 1.79 | 85 ns | 768 B |
| 64 | 256 | 1.10 | 0.08 | 1.23 | 95 ns | 3 KB |
| 128 | 512 | 1.13 | 0.09 | 1.21 | 106 ns | 6 KB |
| **256** | 1024 | **1.07** | 0.04 | **1.09** | 111 ns | 12 KB |
| 1024 | 4096 | 1.05 | 0.03 | 1.05 | 124 ns | 48 KB |

**Default: 256** (`DEFAULT_VNODES_PER_WEIGHT`), the smallest count whose worst case over 2..10 nodes stays below the
PRD's 1.2 target; 1024 buys little (1.05) for 4x the memory and build time. Note 64 beats 128 for 4 nodes: with few
points the result depends on where they happen to fall; only the worst case over many N is a fair comparison.

## Weights

A node with weight w gets `round(vnodes x w)` points, so about w times the keys of a weight-1 node. Measured (3 nodes of
weight 1 + `big` of weight 2, expected 0.4 / 0.2): ring `big` 0.388, others 0.18-0.22; rendezvous 0.400 / 0.20.
Rendezvous is exact in expectation; the ring is as good as its vnode sample.

## Hash quality

Measured (`hash_quality`): chi-square per degree of freedom over 1024 buckets of the top 10 bits (~1 = uniform), and the
max/avg load of a 4-node ring that uses the same hash for keys and vnode labels.

| Hash | sequential ids: chi2/df | ring max/avg | UUIDs: chi2/df | ring max/avg |
| --- | --- | --- | --- | --- |
| murmur3 | 1.05 | 1.07 | 0.95 | 1.06 |
| FNV-1a 32 | 1.67 | **1.46** | 0.95 | **1.48** |
| char-sum | 1 000 000 | **4.0** (everything on one node) | 1 000 000 | 4.0 |

FNV-1a spreads random keys well, but the vnode labels `node-0#0`, `node-0#1`, ... differ in their last bytes only and
FNV's weak avalanche keeps their points close together: the ring is unbalanced even though the KEYS are spread. A
char-sum puts every key and every vnode in a tiny arc near 0. Both are kept in `src/hash/weak.ts` for this comparison
only; a lint test (`tests/ring`) fails if anything else imports them.

## Rendezvous hashing, the alternative

Highest random weight: every node scores `hash(key, node)` and the best wins (weighted: `-w / ln(u)`). Same minimal
movement as the ring, exact balance in expectation, no vnodes, no sorted array. The cost: a lookup hashes the key once
per node, O(N) instead of O(log points). For the handful of Redis nodes and shards here either works; the ring was
chosen because it is what the PRD asks to build and its lookup cost does not grow with the node count.
`RendezvousRouter` stays in the package as a benchmark baseline only.

## Versioned membership

```ts
interface Membership { ringId: string; epoch: number; vnodesPerWeight: number; hash: 'murmur3';
                       nodes: { id: string; weight: number; state: 'active' | 'draining' }[] }
nextMembership(m, { op: 'add' | 'remove' | 'reweight' | 'drain' | 'activate', id, weight? })   // epoch + 1
fromMembership(m): VersionedRing      // .lookup(key), .lookupForWrite(key), .epoch, .fingerprint
fingerprint(m)                        // SHA-256 of the canonical JSON (nodes sorted)
isStale(localEpoch, remoteEpoch)
```

- Every change is a new membership with `epoch + 1`; impossible changes (duplicate add, unknown node, draining a
  draining node) throw. A membership with no node, or no active node, is legal but `membershipWarnings` flags it.
- **Fingerprint:** two routers on the same epoch must hold the same fingerprint; different fingerprints mean the
  membership changed without an epoch bump (step 5b counts it).
- **Draining:** a draining node stays on the read ring (its keys may still be there during a reshard) and leaves the
  write ring: `lookupForWrite` sends its keys exactly where they will live once it is removed (tested).

## Tests

- `packages/hashring` (unit): the murmur3 vectors, ring edge cases with a controlled hash (wrap-around, same-hash
  collisions, add order, weights), membership transitions and fingerprints, draining, the baselines and `diff`.
- `tests/ring` (`make test`): fast-check properties (determinism; adding moves keys only to the new node; removing
  only from the removed one; add-then-remove is the identity), 1M-key sweeps (moved fraction within 0.03 of 1/(N+1),
  max/avg < 1.2 for N = 2..10, weight-2 share within 0.03), ring vs modulo for N = 2..8, char-sum vs murmur3, and the
  lint against the baselines. The properties were mutation-checked (a modulo-like change fails 12 of 20).
- `tools/ring-bench all --smoke` (10k keys) runs in `make test` as the benchmark's smoke test.
