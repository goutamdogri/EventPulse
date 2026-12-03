import fc from 'fast-check';
import { Registry } from '@prometheus-io/client';
import { LeaseLimiter, LimiterMetrics, MemoryLeaseSource, MemoryTokenBucket, leaseConfigFromEnv, tokenParams } from './index.js';
import type { LeaseGrant, LeaseSource, TokenParams } from './index.js';

const clockAt = (t = 1_000_000) => {
  const c = { t, now: () => c.t };
  return c;
};

describe('LeaseLimiter (fake clock, in-memory bucket)', () => {
  it('spends locally: one lease call per LEASE_SIZE requests while tokens last', async () => {
    const clock = clockAt();
    const src = new MemoryLeaseSource();
    const lim = new LeaseLimiter({ source: src, size: 10, clock });
    const spec = { ratePerS: 1, burst: 100 };
    let allowed = 0;
    for (let i = 0; i < 100; i++) if ((await lim.consume('t', spec)).allowed) allowed++;
    expect(allowed).toBe(100);
    expect(src.calls).toHaveLength(10);
    expect(lim.stats).toMatchObject({ requests: 100, leaseCalls: 10, granted: 100, localHits: 100 });
  });

  it('never spends more than it leased; an empty bucket denies locally until a whole lease has refilled', async () => {
    const clock = clockAt();
    const src = new MemoryLeaseSource();
    const lim = new LeaseLimiter({ source: src, size: 5, clock, ttlMs: 60_000 });
    const spec = { ratePerS: 10, burst: 12 };
    let allowed = 0;
    for (let i = 0; i < 20; i++) if ((await lim.consume('t', spec)).allowed) allowed++;
    expect(allowed).toBe(12); // 5 + 5 + partial 2
    expect(lim.stats.granted).toBe(12);
    const no = await lim.consume('t', spec);
    // the third lease came back short (2 of 5): the next one is due when the other 3 are back, 300 ms at 10/s
    expect(no).toMatchObject({ allowed: false, retryAfterMs: 300, source: 'lease' });
    const calls = src.calls.length;
    for (let i = 0; i < 50; i++) expect((await lim.consume('t', spec)).allowed).toBe(false);
    expect(src.calls.length).toBe(calls); // denied without Redis
    clock.t += 299;
    expect((await lim.consume('t', spec)).allowed).toBe(false);
    clock.t += 1;
    expect((await lim.consume('t', spec)).allowed).toBe(true);
    expect(lim.balance('t')).toBe(2); // one call brought the 3 refilled tokens
    expect(src.calls.length).toBe(calls + 1);
  });

  it('leased tokens expire after LEASE_TTL_MS and are not returned', async () => {
    const clock = clockAt();
    const src = new MemoryLeaseSource();
    const lim = new LeaseLimiter({ source: src, size: 10, clock, ttlMs: 1_000 });
    const spec = { ratePerS: 1, burst: 20 };
    for (let i = 0; i < 3; i++) await lim.consume('t', spec);
    expect(lim.balance('t')).toBe(7);
    clock.t += 1_000;
    await lim.consume('t', spec);
    expect(lim.stats.expired).toBe(7);
    expect(src.calls).toHaveLength(2);
    expect(lim.balance('t')).toBe(9);
    // the bucket lost the 7: 20 - 10 - 10 + 1 s x 1/s refill = 1 left
    expect(src.bucket.peek(src.calls[0].key, clock.t)!.t).toBe(1_000_000);
  });

  it('single-flight: concurrent misses of one tenant never run two lease calls at once', async () => {
    const clock = clockAt();
    const inner = new MemoryLeaseSource();
    let active = 0;
    let maxActive = 0;
    const slow: LeaseSource = {
      async take(k: string, p: TokenParams, want: number, need: number, now: number): Promise<LeaseGrant> {
        active++;
        maxActive = Math.max(maxActive, active);
        await new Promise((r) => setTimeout(r, 5));
        active--;
        return inner.take(k, p, want, need, now);
      },
    };
    const lim = new LeaseLimiter({ source: slow, size: 10, clock });
    const ds = await Promise.all(Array.from({ length: 50 }, () => lim.consume('t', { ratePerS: 1, burst: 1_000 })));
    expect(ds.filter((d) => d.allowed)).toHaveLength(50);
    expect(maxActive).toBe(1);
    expect(inner.calls).toHaveLength(5);
  });

  it('cost above the burst is never satisfiable and costs no Redis call; cost > lease size leases the need', async () => {
    const src = new MemoryLeaseSource();
    const lim = new LeaseLimiter({ source: src, size: 2, clock: clockAt() });
    expect(await lim.consume('t', { ratePerS: 1, burst: 5 }, 6)).toMatchObject({ allowed: false, retryAfterMs: -1 });
    expect(src.calls).toHaveLength(0);
    expect((await lim.consume('t', { ratePerS: 1, burst: 5 }, 4)).allowed).toBe(true);
    expect(src.calls[0]).toMatchObject({ want: 4, need: 4 });
  });

  it('adaptive size: ~ observed rate x LEASE_TARGET_MS, capped at burst / nodes', async () => {
    const clock = clockAt();
    const src = new MemoryLeaseSource();
    const lim = new LeaseLimiter({ source: src, size: { targetMs: 100, nodes: 2 }, clock, ttlMs: 60_000 });
    const spec = { ratePerS: 10_000, burst: 1_000 };
    for (let i = 0; i < 3_000; i++) {
      clock.t += 5; // 200/s
      await lim.consume('t', spec);
    }
    const last = src.calls.at(-1)!;
    expect(last.want).toBeGreaterThanOrEqual(18);
    expect(last.want).toBeLessThanOrEqual(22); // 200/s x 100 ms = 20
    const burst = new LeaseLimiter({ source: new MemoryLeaseSource(), size: { targetMs: 10_000, nodes: 4 }, clock });
    expect(burst.leaseSizeFor({ rate: 1_000 }, 100)).toBe(25); // burst / nodes
  });

  it('metrics', async () => {
    const registry = new Registry();
    const lim = new LeaseLimiter({ source: new MemoryLeaseSource(), size: 3, clock: clockAt(), metrics: new LimiterMetrics(registry) });
    for (let i = 0; i < 6; i++) await lim.consume('t', { ratePerS: 1, burst: 4 });
    const text = await registry.metrics();
    expect(text).toMatch(/ep_ratelimit_lease_requests_total\{outcome="full"\} 1/);
    expect(text).toMatch(/ep_ratelimit_lease_requests_total\{outcome="partial"\} 1/);
    expect(text).toMatch(/ep_ratelimit_lease_granted_tokens_total 4/);
    expect(text).toMatch(/ep_ratelimit_lease_local_hits_total\{decision="allowed"\} 4/);
    expect(text).toMatch(/ep_ratelimit_decisions_total\{algorithm="lease",decision="denied",source="lease"\} 2/);
  });

  it('env: LIMITER_MODE, LEASE_SIZE / LEASE_TARGET_MS + LEASE_NODES, LEASE_TTL_MS', () => {
    expect(leaseConfigFromEnv({})).toEqual({ mode: 'direct', size: 10, ttlMs: 1_000 });
    expect(leaseConfigFromEnv({ LIMITER_MODE: 'lease', LEASE_SIZE: '25', LEASE_TTL_MS: '500' })).toEqual({ mode: 'lease', size: 25, ttlMs: 500 });
    expect(leaseConfigFromEnv({ LEASE_TARGET_MS: '50', LEASE_NODES: '3' }).size).toEqual({ targetMs: 50, nodes: 3 });
    expect(() => leaseConfigFromEnv({ LIMITER_MODE: 'local' })).toThrow(/LIMITER_MODE/);
  });
});

describe('lease bound (property)', () => {
  it('N nodes sharing one bucket: allowed in ANY interval <= rate x T + burst + nodes x (LEASE_SIZE + maxCost - 1)', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 4 }),
        fc.integer({ min: 1, max: 8 }),
        fc.record({ ratePerS: fc.integer({ min: 1, max: 200 }), burst: fc.integer({ min: 8, max: 40 }) }),
        fc.array(fc.record({ node: fc.nat(3), dt: fc.integer({ min: 0, max: 60 }), cost: fc.integer({ min: 1, max: 3 }) }), { minLength: 1, maxLength: 200 }),
        async (nodes, size, spec, reqs) => {
          const clock = clockAt();
          const bucket = new MemoryTokenBucket();
          const lims = Array.from({ length: nodes }, () => new LeaseLimiter({ source: new MemoryLeaseSource(bucket), size, clock, ttlMs: 500 }));
          const ok: { t: number; cost: number }[] = [];
          for (const r of reqs) {
            clock.t += r.dt;
            if ((await lims[r.node % nodes].consume('t', spec, r.cost)).allowed) ok.push({ t: clock.t, cost: r.cost });
          }
          const { rateMilli, burst } = tokenParams(spec);
          const slack = nodes * (size + 3 - 1);
          for (let i = 0; i < ok.length; i++) {
            let spent = 0;
            for (let j = i; j < ok.length; j++) {
              spent += ok[j].cost;
              if (spent * 1_000_000 > rateMilli * (ok[j].t - ok[i].t) + (burst + slack) * 1_000_000) return false;
            }
          }
          return true;
        },
      ),
      { numRuns: 300 },
    );
  });
});
