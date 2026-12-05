// Step 9 (S6-F9): plan computation (planMoves) and the rebalancer's step (planProgress), no database.
import { planMoves, planProgress, ringOf } from './rebalance.js';
import type { PlanInput } from './rebalance.js';
import type { ShardInfo } from './types.js';
import { DirectoryConflictError } from './types.js';

const shard = (id: string, state: ShardInfo['state'] = 'active', weight = 1): ShardInfo => ({ shardId: id, dsnTxn: `postgres://h/${id}`, dsnSession: `postgres://h/${id}_s`, dsnReplica: null, weight, state });
const SHARDS = [shard('s1'), shard('s2'), shard('s3'), shard('s4', 'spare'), shard('s9', 'retired')];
const N = 3_000;
const tenants = Array.from({ length: N }, (_, i) => `t${i}`);
/** every tenant where the current ring (s1..s3) puts it */
function atRingPositions(): PlanInput['placements'] {
  const ring = ringOf(SHARDS.filter((s) => s.state === 'active'))!;
  return tenants.map((t) => ({ tenantId: t, shardId: ring.lookup(t), epoch: 1, status: 'active' as const }));
}
const input = (o: Partial<PlanInput>): PlanInput => ({ kind: 'rebalance', shards: SHARDS, placements: atRingPositions(), overrides: [], ...o });
const unique = (xs: string[]) => new Set(xs).size === xs.length;

describe('planMoves: add_shard', () => {
  it('moves exactly the tenants the candidate ring gives to the new shard: ~1/4 of them, all to s4, nobody else', () => {
    const out = planMoves(input({ kind: 'add_shard', shardId: 's4' }));
    expect(out.expectedFraction).toBeCloseTo(0.25, 9);
    expect(out.moves.length / N).toBeGreaterThan(0.21);
    expect(out.moves.length / N).toBeLessThan(0.29);
    expect(out.moves.every((m) => m.to === 's4' && m.from !== 's4' && m.reason === 'ring')).toBe(true);
    expect(unique(out.moves.map((m) => m.tenantId))).toBe(true);
    const ring = ringOf([shard('s1'), shard('s2'), shard('s3'), shard('s4')])!;
    const want = tenants.filter((t) => ring.lookup(t) === 's4');
    expect(out.moves.map((m) => m.tenantId).sort()).toEqual(want.sort());
    expect(out.ring.map((r) => r.shardId)).toEqual(['s1', 's2', 's3', 's4']);
  });

  it('pinned tenants and tenants already migrating are skipped and reported; the prefix limits the scope', () => {
    const all = planMoves(input({ kind: 'add_shard', shardId: 's4' })).moves.map((m) => m.tenantId);
    const [pinned, moving] = all;
    const out = planMoves(input({ kind: 'add_shard', shardId: 's4', overrides: [{ tenantId: pinned, shardId: 's1', reason: 'big', createdBy: 'op' }], migrating: new Set([moving]) }));
    expect(out.skipped).toEqual({ pinned: [pinned], migrating: [moving] });
    expect(out.moves.map((m) => m.tenantId)).not.toContain(pinned);
    expect(out.moves).toHaveLength(all.length - 2);
    const scoped = planMoves(input({ kind: 'add_shard', shardId: 's4', tenantPrefix: 't1' }));
    expect(scoped.considered).toBe(tenants.filter((t) => t.startsWith('t1')).length);
    expect(scoped.moves.every((m) => m.tenantId.startsWith('t1'))).toBe(true);
  });

  it('refuses a retired shard', () => {
    expect(() => planMoves(input({ kind: 'add_shard', shardId: 's9' }))).toThrow(DirectoryConflictError);
  });
});

describe('planMoves: drain_shard', () => {
  it('sends every tenant of s2 somewhere else (its owner on the ring without s2), no tenant twice', () => {
    const placements = atRingPositions();
    const onS2 = placements.filter((p) => p.shardId === 's2').map((p) => p.tenantId);
    const out = planMoves(input({ kind: 'drain_shard', shardId: 's2', placements }));
    expect(out.moves.map((m) => m.tenantId).sort()).toEqual(onS2.sort());
    expect(out.moves.every((m) => m.from === 's2' && (m.to === 's1' || m.to === 's3'))).toBe(true);
    expect(unique(out.moves.map((m) => m.tenantId))).toBe(true);
    const ring = ringOf([shard('s1'), shard('s3')])!;
    expect(out.moves.every((m) => m.to === ring.lookup(m.tenantId))).toBe(true);
  });

  it('a tenant pinned elsewhere goes to its pin; a tenant pinned TO the drained shard refuses the plan', () => {
    const placements = atRingPositions();
    const [a, b] = placements.filter((p) => p.shardId === 's2').map((p) => p.tenantId);
    const out = planMoves(input({ kind: 'drain_shard', shardId: 's2', placements, overrides: [{ tenantId: a, shardId: 's3', reason: 'x', createdBy: 'op' }] }));
    expect(out.moves.find((m) => m.tenantId === a)).toMatchObject({ to: 's3', reason: 'override' });
    expect(() => planMoves(input({ kind: 'drain_shard', shardId: 's2', placements, overrides: [{ tenantId: b, shardId: 's2', reason: 'x', createdBy: 'op' }] }))).toThrow(/pinned to s2/);
  });

  it('refuses to drain the last active shard', () => {
    expect(() => planMoves({ kind: 'drain_shard', shardId: 's1', shards: [shard('s1')], placements: [], overrides: [] })).toThrow(/no active shard/);
  });
});

describe('planMoves: rebalance', () => {
  it('nothing to do when every tenant is at its ring position; a pinned tenant moves to its pin', () => {
    expect(planMoves(input({})).moves).toEqual([]);
    const placements = atRingPositions();
    const t = placements.find((p) => p.shardId === 's1')!.tenantId;
    const out = planMoves(input({ placements, overrides: [{ tenantId: t, shardId: 's2', reason: 'big', createdBy: 'op' }] }));
    expect(out.moves).toEqual([{ tenantId: t, from: 's1', to: 's2', reason: 'override' }]);
  });

  it('tenants bootstrapped on s1 go to their ring position', () => {
    const placements = tenants.map((t) => ({ tenantId: t, shardId: 's1', epoch: 1, status: 'active' as const }));
    const out = planMoves(input({ placements }));
    expect(out.moves.every((m) => m.from === 's1' && m.to !== 's1')).toBe(true);
    expect(out.moves.length / N).toBeGreaterThan(0.6); // ~2/3
  });
});

describe('planProgress', () => {
  const m = (i: number, state: string, queued = false, flipped = false) => ({ migrationId: `m_${String(i).padStart(3, '0')}`, state: state as any, queued, progress: flipped ? { flipped_at: 'x' } : {} });

  it('releases the first batch up to max_parallel, at a batch boundary', () => {
    const ms = Array.from({ length: 7 }, (_, i) => m(i, 'PLANNED', true));
    const p = planProgress(ms, 3, 2);
    expect(p).toMatchObject({ release: ['m_000', 'm_001'], batchBoundary: true, batch: 0, batches: 3, finished: false });
  });

  it('within a batch: releases as moving ones finish, never more than max_parallel moving; no boundary', () => {
    const ms = [m(0, 'CLEANUP'), m(1, 'COPYING'), m(2, 'PLANNED', true), m(3, 'PLANNED', true)];
    expect(planProgress(ms, 3, 2)).toMatchObject({ release: ['m_002'], batchBoundary: false, batch: 0 });
    const full = [m(0, 'COPYING'), m(1, 'DUAL_WRITE'), m(2, 'PLANNED', true)];
    expect(planProgress(full, 3, 2).release).toEqual([]);
  });

  it('the next batch waits until the current one is moved (a flipped CUTOVER counts as moved)', () => {
    const ms = [m(0, 'DONE'), m(1, 'CUTOVER', false, true), m(2, 'CUTOVER'), m(3, 'PLANNED', true)];
    expect(planProgress(ms, 3, 5)).toMatchObject({ release: [], batch: 0 });
    ms[2] = m(2, 'ABORTED');
    expect(planProgress(ms, 3, 5)).toMatchObject({ release: ['m_003'], batchBoundary: true, batch: 1, counts: { moved: 2, aborted: 1, queued: 1, moving: 0 } });
  });

  it('finished when everything is moved or aborted', () => {
    expect(planProgress([m(0, 'DONE'), m(1, 'CLEANUP'), m(2, 'ABORTED')], 2, 1)).toMatchObject({ finished: true, batch: -1 });
    expect(planProgress([], 2, 1).finished).toBe(true);
  });
});
