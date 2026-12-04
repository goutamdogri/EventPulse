// Versioned ring membership (Stage 6, step 4b, S6-F4).
//
// A Membership is the whole description of a ring: which nodes, their weights and states, the vnode count and the
// hash. Every change makes a new membership with epoch + 1 (nextMembership); routers compare epochs to know whether
// their view is stale (isStale), and two routers on the SAME epoch must have the same fingerprint (SHA-256 of the
// canonical JSON): if not, the membership was changed without bumping the epoch (step 5b counts it).
//
// Node states:
//   active     owns keys for reads and writes
//   draining   still on the ring for READS (its keys may still live there during a reshard) but no longer takes
//              WRITES: lookupForWrite() skips it (the drain strategy of step 5a moves its keys away, then it is removed)

import { createHash } from 'node:crypto';
import { HashRing } from './ring.js';

export type NodeState = 'active' | 'draining';

export interface MemberNode {
  id: string;
  weight: number;
  state: NodeState;
}

export interface Membership {
  ringId: string;
  epoch: number;
  vnodesPerWeight: number;
  hash: 'murmur3';
  nodes: MemberNode[];
}

export type MembershipChange =
  | { op: 'add'; id: string; weight?: number; state?: NodeState }
  | { op: 'remove'; id: string }
  | { op: 'reweight'; id: string; weight: number }
  | { op: 'drain'; id: string }
  | { op: 'activate'; id: string };

export class MembershipError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'MembershipError';
  }
}

const sortNodes = (ns: readonly MemberNode[]) => [...ns].sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));

/** Canonical JSON: fixed key order, nodes sorted by id. Equal memberships give equal strings. */
export function canonicalMembership(m: Membership): string {
  return JSON.stringify({
    ringId: m.ringId,
    epoch: m.epoch,
    vnodesPerWeight: m.vnodesPerWeight,
    hash: m.hash,
    nodes: sortNodes(m.nodes).map((n) => ({ id: n.id, weight: n.weight, state: n.state })),
  });
}

/** SHA-256 (hex) of the canonical JSON. */
export function fingerprint(m: Membership): string {
  return createHash('sha256').update(canonicalMembership(m)).digest('hex');
}

/** Throws MembershipError when m is not a valid membership. */
export function validateMembership(m: Membership): Membership {
  if (!m || typeof m !== 'object') throw new MembershipError('membership: an object');
  if (typeof m.ringId !== 'string' || !/^[a-z0-9_-]{1,64}$/.test(m.ringId)) throw new MembershipError(`ringId: [a-z0-9_-]{1,64}, got ${JSON.stringify(m.ringId)}`);
  if (!Number.isSafeInteger(m.epoch) || m.epoch < 0) throw new MembershipError(`epoch: a non-negative integer, got ${m.epoch}`);
  if (!Number.isInteger(m.vnodesPerWeight) || m.vnodesPerWeight < 1 || m.vnodesPerWeight > 100_000) throw new MembershipError(`vnodesPerWeight: 1..100000, got ${m.vnodesPerWeight}`);
  if (m.hash !== 'murmur3') throw new MembershipError(`hash: murmur3, got ${JSON.stringify(m.hash)}`);
  if (!Array.isArray(m.nodes)) throw new MembershipError('nodes: an array');
  const seen = new Set<string>();
  for (const n of m.nodes) {
    if (typeof n.id !== 'string' || n.id.length === 0 || n.id.length > 200) throw new MembershipError(`node id: a non-empty string, got ${JSON.stringify(n.id)}`);
    if (seen.has(n.id)) throw new MembershipError(`node ${n.id} twice`);
    seen.add(n.id);
    if (!(Number.isFinite(n.weight) && n.weight > 0)) throw new MembershipError(`node ${n.id}: weight > 0, got ${n.weight}`);
    if (n.state !== 'active' && n.state !== 'draining') throw new MembershipError(`node ${n.id}: state active | draining, got ${JSON.stringify(n.state)}`);
  }
  return m;
}

/** An empty membership at epoch 0. */
export function emptyMembership(ringId: string, vnodesPerWeight = 256): Membership {
  return validateMembership({ ringId, epoch: 0, vnodesPerWeight, hash: 'murmur3', nodes: [] });
}

/** The membership after one change, epoch + 1. Throws MembershipError on an impossible change. */
export function nextMembership(m: Membership, change: MembershipChange): Membership {
  validateMembership(m);
  const nodes = m.nodes.map((n) => ({ ...n }));
  const find = (id: string) => {
    const n = nodes.find((x) => x.id === id);
    if (!n) throw new MembershipError(`${change.op} ${id}: no such node on ring ${m.ringId}`);
    return n;
  };
  switch (change.op) {
    case 'add':
      if (nodes.some((n) => n.id === change.id)) throw new MembershipError(`add ${change.id}: already on ring ${m.ringId}`);
      nodes.push({ id: change.id, weight: change.weight ?? 1, state: change.state ?? 'active' });
      break;
    case 'remove':
      find(change.id);
      nodes.splice(nodes.findIndex((n) => n.id === change.id), 1);
      break;
    case 'reweight': {
      const n = find(change.id);
      if (n.weight === change.weight) throw new MembershipError(`reweight ${change.id}: weight is already ${change.weight}`);
      n.weight = change.weight;
      break;
    }
    case 'drain': {
      const n = find(change.id);
      if (n.state === 'draining') throw new MembershipError(`drain ${change.id}: already draining`);
      n.state = 'draining';
      break;
    }
    case 'activate': {
      const n = find(change.id);
      if (n.state === 'active') throw new MembershipError(`activate ${change.id}: already active`);
      n.state = 'active';
      break;
    }
    default:
      throw new MembershipError(`unknown change ${JSON.stringify(change)}`);
  }
  return validateMembership({ ...m, epoch: m.epoch + 1, nodes: sortNodes(nodes) });
}

/** What is legal but worth a warning: a ring that cannot take writes, or takes no reads at all. */
export function membershipWarnings(m: Membership): string[] {
  const w: string[] = [];
  if (m.nodes.length === 0) w.push('no_nodes: every lookup fails');
  else if (!m.nodes.some((n) => n.state === 'active')) w.push('no_active_node: every lookupForWrite fails');
  return w;
}

/** true when the local view (epoch) is older than the remote one. */
export const isStale = (local: number, remote: number): boolean => local < remote;

/**
 * A ring built from a membership: reads see every node (active and draining), writes only the active ones. Pure:
 * the same membership always builds the same VersionedRing.
 */
export class VersionedRing {
  readonly membership: Membership;
  readonly epoch: number;
  readonly fingerprint: string;
  /** Every node: where a key may live now. */
  readonly ring: HashRing;
  /** Active nodes only: where a key is written (the same object as `ring` when nothing drains). */
  readonly writeRing: HashRing;

  constructor(m: Membership) {
    this.membership = validateMembership(m);
    this.epoch = m.epoch;
    this.fingerprint = fingerprint(m);
    this.ring = new HashRing({ vnodesPerWeight: m.vnodesPerWeight });
    for (const n of m.nodes) this.ring.add({ id: n.id, weight: n.weight });
    const active = m.nodes.filter((n) => n.state === 'active');
    if (active.length === m.nodes.length) this.writeRing = this.ring;
    else {
      this.writeRing = new HashRing({ vnodesPerWeight: m.vnodesPerWeight });
      for (const n of active) this.writeRing.add({ id: n.id, weight: n.weight });
    }
  }

  /** The node that owns key for reads (active or draining). */
  lookup(key: string): string {
    return this.ring.lookup(key);
  }

  /** The node that takes a write of key: never a draining node. */
  lookupForWrite(key: string): string {
    return this.writeRing.lookup(key);
  }

  isStaleAgainst(remoteEpoch: number): boolean {
    return isStale(this.epoch, remoteEpoch);
  }
}

/** The plan's HashRing.fromMembership: the VersionedRing of a membership. */
export const fromMembership = (m: Membership): VersionedRing => new VersionedRing(m);
