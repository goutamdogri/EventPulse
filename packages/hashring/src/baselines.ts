// What the ring is compared against (Stage 6, step 4b, S6-F4). For tests and tools/ring-bench ONLY: a lint test
// (tests/ring) fails if services or other packages import them.
//
//   ModuloRouter      owner = nodes[hash(key) mod N]. Changing N changes the owner of almost every key: going from
//                     N to N+1 nodes, a key stays only if hash mod N = hash mod (N+1), about 1 in N+1 keys, so about
//                     N/(N+1) of them move (3 -> 4 nodes: ~75 %).
//   RendezvousRouter  highest random weight: each node scores hash(key, node), the best score wins; weighted with
//                     -weight / ln(u). Moves 1/(N+1) like the ring, perfectly balanced in expectation, no vnodes, but
//                     a lookup costs O(N) hashes instead of O(log points).

import { murmur3 } from './hash/murmur3.js';
import type { HashFn, NodeSpec } from './ring.js';

/** Anything that maps a key to a node. */
export interface Router {
  lookup(key: string): string;
}

export class ModuloRouter implements Router {
  private readonly nodes: string[];
  constructor(nodes: readonly string[], private readonly hash: HashFn = murmur3) {
    if (nodes.length === 0) throw new Error('ModuloRouter: no nodes');
    this.nodes = [...nodes];
  }
  lookup(key: string): string {
    return this.nodes[(this.hash(key) >>> 0) % this.nodes.length];
  }
}

export class RendezvousRouter implements Router {
  private readonly nodes: Required<NodeSpec>[];
  constructor(nodes: readonly NodeSpec[], private readonly hash: HashFn = murmur3) {
    if (nodes.length === 0) throw new Error('RendezvousRouter: no nodes');
    this.nodes = nodes.map((n) => ({ id: n.id, weight: n.weight ?? 1 }));
  }
  lookup(key: string): string {
    let best = '';
    let bestScore = Number.NEGATIVE_INFINITY;
    for (const n of this.nodes) {
      const u = ((this.hash(`${key}\u0000${n.id}`) >>> 0) + 0.5) / 2 ** 32; // in (0, 1)
      const score = -n.weight / Math.log(u);
      if (score > bestScore || (score === bestScore && n.id < best)) {
        bestScore = score;
        best = n.id;
      }
    }
    return best;
  }
}
