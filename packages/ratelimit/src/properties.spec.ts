// Property-based tests (fast-check) on the in-memory twins, which the oracle test ties to the Lua scripts.
import fc from 'fast-check';
import { MemoryLimiter, MemoryTokenBucket, tokenParams, windowParams } from './index.js';

const steps = fc.array(fc.record({ dt: fc.oneof(fc.integer({ min: 0, max: 5 }), fc.integer({ min: 0, max: 3_000 })), cost: fc.integer({ min: 1, max: 8 }) }), { minLength: 1, maxLength: 150 });
const tokenSpec = fc.record({ ratePerS: fc.integer({ min: 1, max: 50_000 }).map((m) => m / 1000), burst: fc.integer({ min: 1, max: 20 }) });
const windowSpec = fc.record({ ratePerS: fc.integer({ min: 1, max: 50 }), burst: fc.constant(1), windowMs: fc.integer({ min: 10, max: 2_000 }) });

function run(algorithm: 'token' | 'fixed' | 'sliding' | 'sliding-log', spec: { ratePerS: number; burst: number; windowMs?: number }, seq: { dt: number; cost: number }[]) {
  let t = 1_000_000;
  const lim = new MemoryLimiter(algorithm, { clock: { now: () => t } });
  const out: { t: number; cost: number; allowed: boolean; remaining: number; retry: number }[] = [];
  for (const s of seq) {
    t += s.dt;
    const d = lim.consumeSync('p', spec, s.cost);
    out.push({ t, cost: s.cost, allowed: d.allowed, remaining: d.remaining, retry: d.retryAfterMs });
  }
  return { lim, out };
}

describe('properties', () => {
  it('[G19.bucket-bound] token bucket: units spent in ANY interval [a, b] <= rate x (b - a) + burst', () => {
    fc.assert(
      fc.property(tokenSpec, steps, (spec, seq) => {
        const { out } = run('token', spec, seq);
        const { rateMilli, burst } = tokenParams(spec);
        const ok = out.filter((o) => o.allowed);
        for (let i = 0; i < ok.length; i++) {
          let spent = 0;
          for (let j = i; j < ok.length; j++) {
            spent += ok[j].cost;
            // integer form of spent <= rate x T / 1000 + burst
            if (spent * 1_000_000 > rateMilli * (ok[j].t - ok[i].t) + burst * 1_000_000) return false;
          }
        }
        return true;
      }),
      { numRuns: 500 },
    );
  });

  it('[G19.bucket-balance] token bucket: the balance is never negative and never above the burst', () => {
    fc.assert(
      fc.property(tokenSpec, steps, (spec, seq) => {
        let t = 0;
        const b = new MemoryTokenBucket();
        const p = tokenParams(spec);
        for (const s of seq) {
          t += s.dt;
          b.step('k', p, s.cost, t);
          const st = b.peek('k', t);
          if (!st) continue; // nothing written yet (cost above the burst): the bucket is full
          if (st.t < 0 || st.t > p.burst * 1_000_000 || !Number.isInteger(st.t)) return false;
        }
        return true;
      }),
      { numRuns: 500 },
    );
  });

  it('[G19.retry-after-exact] token bucket: Retry-After is exact from any state (retry - 1 denied, retry allowed)', () => {
    fc.assert(
      fc.property(tokenSpec, steps, fc.integer({ min: 1, max: 8 }), (spec, seq, cost) => {
        const p = tokenParams(spec);
        if (cost > p.burst) return true;
        let t = 0;
        const b = new MemoryTokenBucket();
        for (const s of seq) b.step('k', p, s.cost, (t += s.dt));
        const st = b.peek('k', t);
        const probe = (at: number) => {
          const c = new MemoryTokenBucket();
          if (st) c.store.set('k', { ...st }, Infinity, t);
          return c.step('k', p, cost, at);
        };
        const now = probe(t);
        if (now[0] === 1) return true;
        const r = now[2];
        return r >= 1 && (r === 1 || probe(t + r - 1)[0] === 0) && probe(t + r)[0] === 1;
      }),
      { numRuns: 500 },
    );
  });

  it('sliding log: never more than the limit inside any window', () => {
    fc.assert(
      fc.property(windowSpec, steps, (spec, seq) => {
        const { out } = run('sliding-log', spec, seq);
        const { limit, windowMs } = windowParams(spec);
        const ok = out.filter((o) => o.allowed);
        for (const a of ok) {
          const inWindow = ok.filter((o) => o.t > a.t - windowMs && o.t <= a.t).reduce((s, o) => s + o.cost, 0);
          if (inWindow > limit) return false;
        }
        return true;
      }),
      { numRuns: 300 },
    );
  });

  it('fixed window: never more than the limit inside one window index', () => {
    fc.assert(
      fc.property(windowSpec, steps, (spec, seq) => {
        const { out } = run('fixed', spec, seq);
        const { limit, windowMs } = windowParams(spec);
        const per = new Map<number, number>();
        for (const o of out) if (o.allowed) per.set(Math.floor(o.t / windowMs), (per.get(Math.floor(o.t / windowMs)) ?? 0) + o.cost);
        return [...per.values()].every((c) => c <= limit);
      }),
      { numRuns: 300 },
    );
  });

  it('every algorithm: remaining >= 0, and a denial says when (> 0) or never (-1)', () => {
    fc.assert(
      fc.property(fc.constantFrom('token', 'fixed', 'sliding', 'sliding-log' as const), windowSpec, steps, (alg, spec, seq) => {
        const { out } = run(alg, { ...spec, burst: 5 }, seq);
        return out.every((o) => o.remaining >= 0 && (o.allowed ? o.retry === 0 : o.retry > 0 || o.retry === -1));
      }),
      { numRuns: 300 },
    );
  });
});
