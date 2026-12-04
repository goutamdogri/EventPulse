import { KeyedSemaphore, WorkerPool } from './caps.js';
import { CommitTracker } from './commit-tracker.js';
import { afterFailure, expired, readTierState, tierHeaders } from './router.js';

const policy = { topics: ['r1', 'r2', 'r3'], delaysMs: [10_000, 60_000, 300_000], jitter: 'full' as const };

describe('router (9c)', () => {
  it('transient -> next tier with full jitter; after the last tier -> dlq; permanent -> dlq', () => {
    expect(afterFailure({ kind: 'transient', reason: 'http_503' }, 0, policy, 1_000, '', () => 0.5)).toEqual({ kind: 'retry', tier: 1, topic: 'r1', notBefore: 6_000, tierAttempts: 1 });
    expect(afterFailure({ kind: 'transient', reason: 'timeout' }, 2, policy, 0, '', () => 1)).toMatchObject({ tier: 3, topic: 'r3', notBefore: 300_000 });
    expect(afterFailure({ kind: 'transient', reason: 'timeout' }, 3, policy, 0)).toEqual({ kind: 'dlq', errorClass: 'TRANSIENT_DELIVERY', code: 'timeout_exhausted', message: '' });
    expect(afterFailure({ kind: 'permanent', reason: 'http_400' }, 0, policy, 0, 'HTTP 400')).toEqual({ kind: 'dlq', errorClass: 'PERMANENT_DELIVERY', code: 'http_400', message: 'HTTP 400' });
  });

  it("Retry-After raises not_before only when later than the tier's", () => {
    expect(afterFailure({ kind: 'transient', reason: 'http_429', retryAfterMs: 120_000 }, 0, policy, 0, '', () => 1)).toMatchObject({ notBefore: 120_000 });
    expect(afterFailure({ kind: 'transient', reason: 'http_429', retryAfterMs: 1_000 }, 0, policy, 0, '', () => 1)).toMatchObject({ notBefore: 10_000 });
  });

  it('max age; tier headers round-trip (origin, attempts, deferrals), originals kept', () => {
    expect(expired(0, 1_000, 1_001)).toBe(true);
    expect(expired(0, 0, 10 ** 12)).toBe(false); // 0 = never
    const origin = { topic: 'actions.pending', partition: 2, offset: '41', firstFailedAt: '2026-12-04T00:00:00.000Z' };
    const hd = tierHeaders({ 'content-type': 'x', 'retry.attempt': '9' }, { notBefore: 5, tierAttempts: 0 }, origin, null, { reason: 'breaker', count: 2 });
    expect(hd['content-type']).toBe('x');
    expect(readTierState(hd)).toEqual({ tierAttempts: 0, notBefore: 5, origin, deferrals: 2 });
    expect(readTierState({})).toEqual({ tierAttempts: 0, notBefore: 0, origin: null, deferrals: 0 });
  });
});

describe('commit tracker (9c)', () => {
  it('commits only the done prefix, in order, whatever order the tasks finish in', () => {
    const t = new CommitTracker();
    for (const o of [10n, 11n, 12n, 13n]) t.take('a', 0, o);
    expect(t.done('a', 0, 12n)).toBeNull();
    expect(t.done('a', 0, 10n)).toBe(11n);
    expect(t.done('a', 0, 13n)).toBeNull(); // 11 still running
    expect(t.done('a', 0, 11n)).toBe(14n);
    expect(t.pending()).toBe(0);
    expect(t.take('a', 0, 13n)).toBe(false); // re-delivered after a seek: ignored
    expect(t.pending()).toBe(0);
    t.take('a', 1, 5n);
    expect(t.done('a', 1, 5n)).toBe(6n); // partitions independent
  });
});

describe('caps (9c)', () => {
  it('keyed semaphore never waits; the worker pool hands slots over in order', async () => {
    const s = new KeyedSemaphore();
    expect([s.tryAcquire('e', 2), s.tryAcquire('e', 2), s.tryAcquire('e', 2), s.tryAcquire('f', 2)]).toEqual([true, true, false, true]);
    s.release('e');
    expect(s.tryAcquire('e', 2)).toBe(true);
    const p = new WorkerPool(1);
    await p.acquire();
    const order: number[] = [];
    const w1 = p.acquire().then(() => order.push(1));
    const w2 = p.acquire().then(() => order.push(2));
    p.release();
    await w1;
    p.release();
    await w2;
    expect(order).toEqual([1, 2]);
    p.release();
    expect(p.inUse).toBe(0);
  });
});
