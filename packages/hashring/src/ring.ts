// Consistent-hash ring with virtual nodes and weights (Stage 6, step 4a, S6-F4).
//
// The 32-bit hash space is a circle. Each node owns round(vnodesPerWeight x weight) points on it (at least 1): the
// hashes of its virtual-node labels "<id>#0", "<id>#1", ... A key belongs to the first point at or after hash(key),
// wrapping past the top of the circle to the first point. Adding a node takes over only the arcs just before its new
// points (keys move only TO it); removing one hands its arcs to the next points (keys move only FROM it); so a change
// to N nodes moves about 1/(N+1) of the keys instead of nearly all of them (modulo hashing, step 4b compares).
//
// Deterministic: points are sorted by (hash, node id, vnode index), so the same membership gives the same ring and the
// same lookups in any process, whatever the order the nodes were added in (two points with the same hash: the smaller
// node id comes first and wins the keys that hash exactly there).
//
// Layout: hashes in a sorted Uint32Array, owners in a parallel Int32Array of indexes into the node id array (compact,
// cache friendly; lookup = one binary search). The arrays are rebuilt on add / remove: membership changes are rare
// and a few thousand points sort in well under a millisecond.

import { murmur3 } from './hash/murmur3.js';

export type HashFn = (key: string, seed?: number) => number;

export interface NodeSpec {
  id: string;
  /** Relative capacity (default 1, > 0, fractional allowed): weight 2 owns about twice the keys of weight 1. */
  weight?: number;
}

export interface RingOptions {
  /** Virtual nodes per unit of weight (default 256: DEFAULT_VNODES_PER_WEIGHT). */
  vnodesPerWeight?: number;
  /** Hash of keys and vnode labels, unsigned 32-bit (default murmur3, seed 0). */
  hash?: HashFn;
}

export class EmptyRingError extends Error {
  constructor() {
    super('lookup on an empty hash ring');
    this.name = 'EmptyRingError';
  }
}

// 256: the smallest count measured with max node load / average < 1.2 for N = 2..10 over 1M keys (128 gave 1.21,
// 256 gave 1.09; lookups ~60 ns). Step 4b publishes the full sweep (tools/ring-bench).
export const DEFAULT_VNODES_PER_WEIGHT = 256;
const RING = 2 ** 32;

interface NodeEntry {
  id: string;
  weight: number;
  /** This node's point hashes, vnode index order (computed once). */
  hashes: Uint32Array;
}

export class HashRing {
  readonly vnodesPerWeight: number;
  private readonly hash: HashFn;
  private readonly nodes = new Map<string, NodeEntry>();
  private ids: string[] = [];
  private hashes = new Uint32Array(0);
  private pointOwner = new Int32Array(0);

  constructor(opts: RingOptions = {}) {
    const v = opts.vnodesPerWeight ?? DEFAULT_VNODES_PER_WEIGHT;
    if (!Number.isInteger(v) || v < 1 || v > 100_000) throw new RangeError(`vnodesPerWeight must be an integer in 1..100000, got ${v}`);
    this.vnodesPerWeight = v;
    this.hash = opts.hash ?? murmur3;
  }

  /** Number of nodes. */
  get size(): number {
    return this.nodes.size;
  }

  /** Number of points on the ring. */
  get points(): number {
    return this.hashes.length;
  }

  /** Points a node of this weight gets. */
  pointsFor(weight: number): number {
    return Math.max(1, Math.round(this.vnodesPerWeight * weight));
  }

  has(id: string): boolean {
    return this.nodes.has(id);
  }

  /** Node ids, sorted. */
  nodeIds(): string[] {
    return [...this.nodes.keys()].sort();
  }

  weightOf(id: string): number | undefined {
    return this.nodes.get(id)?.weight;
  }

  add(node: NodeSpec): void {
    const weight = node.weight ?? 1;
    if (typeof node.id !== 'string' || node.id.length === 0 || node.id.length > 200) throw new TypeError('node id: a non-empty string of at most 200 characters');
    if (!(Number.isFinite(weight) && weight > 0)) throw new RangeError(`node ${node.id}: weight must be a finite number > 0, got ${weight}`);
    if (this.nodes.has(node.id)) throw new Error(`node ${node.id} is already on the ring`);
    const n = this.pointsFor(weight);
    const hashes = new Uint32Array(n);
    for (let i = 0; i < n; i++) hashes[i] = this.hash(`${node.id}#${i}`) >>> 0;
    this.nodes.set(node.id, { id: node.id, weight, hashes });
    this.rebuild();
  }

  /** false (and nothing changes) for an unknown id. */
  remove(id: string): boolean {
    if (!this.nodes.delete(id)) return false;
    this.rebuild();
    return true;
  }

  /** The node that owns key. Throws EmptyRingError when the ring has no node. */
  lookup(key: string): string {
    return this.ids[this.pointOwner[this.indexOf(this.hash(key) >>> 0)]];
  }

  /** The owner of a precomputed hash (benchmarks, diffs over many rings: hash once). */
  lookupHash(h: number): string {
    return this.ids[this.pointOwner[this.indexOf(h >>> 0)]];
  }

  /** Index of the first point with hash >= h, wrapping to 0 past the last point. */
  private indexOf(h: number): number {
    const len = this.hashes.length;
    if (len === 0) throw new EmptyRingError();
    let lo = 0;
    let hi = len;
    const a = this.hashes;
    while (lo < hi) {
      const m = (lo + hi) >>> 1;
      if (a[m] < h) lo = m + 1;
      else hi = m;
    }
    return lo === len ? 0 : lo;
  }

  /** Node -> number of points it has on the ring. */
  owners(): ReadonlyMap<string, number> {
    const out = new Map<string, number>();
    for (const id of this.nodeIds()) out.set(id, this.nodes.get(id)!.hashes.length);
    return out;
  }

  /**
   * Node -> fraction of the 2^32 hash space it owns: each point owns the arc from the previous point (exclusive) to
   * itself (inclusive); the first point also owns the arc that wraps around from the last one. Sums to 1.
   */
  ownership(): ReadonlyMap<string, number> {
    const out = new Map<string, number>(this.nodeIds().map((id) => [id, 0]));
    const a = this.hashes;
    const len = a.length;
    for (let i = 0; i < len; i++) {
      const arc = i === 0 ? a[0] + RING - a[len - 1] : a[i] - a[i - 1];
      const id = this.ids[this.pointOwner[i]];
      out.set(id, out.get(id)! + arc / RING);
    }
    if (len === 1) out.set(this.ids[this.pointOwner[0]], 1);
    return out;
  }

  /** A copy with the same membership and options. */
  clone(): HashRing {
    const r = new HashRing({ vnodesPerWeight: this.vnodesPerWeight, hash: this.hash });
    for (const n of this.nodes.values()) r.nodes.set(n.id, { ...n });
    r.rebuild();
    return r;
  }

  private rebuild(): void {
    this.ids = this.nodeIds();
    const index = new Map(this.ids.map((id, i) => [id, i]));
    let total = 0;
    for (const n of this.nodes.values()) total += n.hashes.length;
    // sort keys: (hash, node index (= sorted id order), vnode index): a total order independent of insertion order
    const order: [number, number, number][] = new Array(total);
    let k = 0;
    for (const n of this.nodes.values()) {
      const ni = index.get(n.id)!;
      for (let v = 0; v < n.hashes.length; v++) order[k++] = [n.hashes[v], ni, v];
    }
    order.sort((x, y) => x[0] - y[0] || x[1] - y[1] || x[2] - y[2]);
    this.hashes = new Uint32Array(total);
    this.pointOwner = new Int32Array(total);
    for (let i = 0; i < total; i++) {
      this.hashes[i] = order[i][0];
      this.pointOwner[i] = order[i][1];
    }
  }
}
