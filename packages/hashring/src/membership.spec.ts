import { MembershipError, VersionedRing, canonicalMembership, emptyMembership, fingerprint, fromMembership, isStale, membershipWarnings, nextMembership, validateMembership } from './membership.js';
import type { Membership } from './membership.js';

const three = (): Membership => ['a', 'b', 'c'].reduce((m, id) => nextMembership(m, { op: 'add', id }), emptyMembership('limiter', 64));

describe('membership', () => {
  it('every change bumps the epoch by one; the input is not modified', () => {
    const m0 = emptyMembership('limiter', 64);
    const m1 = nextMembership(m0, { op: 'add', id: 'a' });
    const m2 = nextMembership(m1, { op: 'add', id: 'b', weight: 2 });
    const m3 = nextMembership(m2, { op: 'reweight', id: 'b', weight: 3 });
    const m4 = nextMembership(m3, { op: 'drain', id: 'a' });
    const m5 = nextMembership(m4, { op: 'activate', id: 'a' });
    const m6 = nextMembership(m5, { op: 'remove', id: 'b' });
    expect([m0, m1, m2, m3, m4, m5, m6].map((m) => m.epoch)).toEqual([0, 1, 2, 3, 4, 5, 6]);
    expect(m6.nodes).toEqual([{ id: 'a', weight: 1, state: 'active' }]);
    expect(m1.nodes).toHaveLength(1);
    expect(m3.nodes.find((n) => n.id === 'b')!.weight).toBe(3);
  });

  it('impossible changes are refused', () => {
    const m = three();
    expect(() => nextMembership(m, { op: 'add', id: 'a' })).toThrow(MembershipError);
    expect(() => nextMembership(m, { op: 'remove', id: 'zz' })).toThrow(/no such node/);
    expect(() => nextMembership(m, { op: 'activate', id: 'a' })).toThrow(/already active/);
    expect(() => nextMembership(nextMembership(m, { op: 'drain', id: 'a' }), { op: 'drain', id: 'a' })).toThrow(/already draining/);
    expect(() => nextMembership(m, { op: 'reweight', id: 'a', weight: 1 })).toThrow(/already/);
    expect(() => nextMembership(m, { op: 'reweight', id: 'a', weight: 0 })).toThrow(/weight/);
    expect(() => validateMembership({ ...m, ringId: 'Bad Id' })).toThrow(/ringId/);
    expect(() => validateMembership({ ...m, nodes: [...m.nodes, m.nodes[0]] })).toThrow(/twice/);
  });

  it('removing the last node is allowed, but flagged; so is a ring with nothing active', () => {
    const one = nextMembership(emptyMembership('cache'), { op: 'add', id: 'a' });
    const none = nextMembership(one, { op: 'remove', id: 'a' });
    expect(membershipWarnings(none)).toEqual(['no_nodes: every lookup fails']);
    expect(membershipWarnings(nextMembership(one, { op: 'drain', id: 'a' }))).toEqual(['no_active_node: every lookupForWrite fails']);
    expect(membershipWarnings(one)).toEqual([]);
  });

  it('fingerprint: stable across node order and object key order, different for any real change', () => {
    const m = three();
    const reordered: Membership = { nodes: [...m.nodes].reverse().map((n) => ({ state: n.state, weight: n.weight, id: n.id })), hash: m.hash, vnodesPerWeight: m.vnodesPerWeight, epoch: m.epoch, ringId: m.ringId };
    expect(fingerprint(reordered)).toBe(fingerprint(m));
    expect(canonicalMembership(reordered)).toBe(canonicalMembership(m));
    expect(fingerprint({ ...m, nodes: m.nodes.map((n) => (n.id === 'b' ? { ...n, weight: 2 } : n)) })).not.toBe(fingerprint(m));
    expect(fingerprint({ ...m, epoch: m.epoch + 1 })).not.toBe(fingerprint(m));
    expect(fingerprint(m)).toMatch(/^[0-9a-f]{64}$/);
  });

  it('isStale compares epochs', () => {
    expect(isStale(3, 4)).toBe(true);
    expect(isStale(4, 4)).toBe(false);
    expect(isStale(5, 4)).toBe(false);
  });
});

describe('VersionedRing', () => {
  it('is pure: the same membership builds the same ring', () => {
    const m = three();
    const a = fromMembership(m);
    const b = new VersionedRing(JSON.parse(JSON.stringify(m)));
    expect(a.epoch).toBe(m.epoch);
    expect(a.fingerprint).toBe(b.fingerprint);
    for (let i = 0; i < 2000; i++) expect(a.lookup(`k${i}`)).toBe(b.lookup(`k${i}`));
    expect(a.writeRing).toBe(a.ring); // nothing drains: one ring
  });

  it('a draining node keeps its keys for reads, takes no writes; its write keys go where they would after its removal', () => {
    const m = three();
    const drained = nextMembership(m, { op: 'drain', id: 'b' });
    const removed = nextMembership(m, { op: 'remove', id: 'b' });
    const vr = fromMembership(drained);
    const before = fromMembership(m);
    const after = fromMembership(removed);
    let reads = 0;
    for (let i = 0; i < 5000; i++) {
      const k = `t_${i}`;
      expect(vr.lookup(k)).toBe(before.lookup(k)); // reads: unchanged while draining
      expect(vr.lookupForWrite(k)).not.toBe('b');
      expect(vr.lookupForWrite(k)).toBe(after.lookup(k));
      if (vr.lookup(k) === 'b') reads++;
    }
    expect(reads).toBeGreaterThan(0);
    expect(vr.isStaleAgainst(drained.epoch + 1)).toBe(true);
  });
});
