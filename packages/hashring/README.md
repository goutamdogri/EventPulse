# @eventpulse/hashring

Consistent hashing implemented here (Stage 6, S6-F4): `murmur3` (x86, 32-bit, UTF-8, checked against published
vectors) and `HashRing` (virtual nodes, weights, add / remove, deterministic lookups).

```ts
import { HashRing } from '@eventpulse/hashring';
const ring = new HashRing();            // 256 virtual nodes per unit of weight, murmur3
ring.add({ id: 'pg-shard-2' });
ring.add({ id: 'pg-shard-3', weight: 2 });
ring.lookup('tenant-42');               // 'pg-shard-2' | 'pg-shard-3'
```

- Same membership, same lookups, whatever the add order (points sorted by hash, node id, vnode index).
- Adding a node moves keys only to it, removing one moves keys only from it: about 1/(N+1) of the keys per change.
- With the default 256 vnodes: max node load / average < 1.2 for 2..10 nodes over 1M keys (measured 1.09 worst; 128
  gave 1.21), lookups ~60 ns.

Properties: `tests/ring` (fast-check + 1M-key sweeps, `make test`). Design, membership and epochs, the modulo
comparison and the benchmarks: [docs/hashring.md](../../docs/hashring.md); numbers from `tools/ring-bench` (`docs/generated/ring-bench.json`).
