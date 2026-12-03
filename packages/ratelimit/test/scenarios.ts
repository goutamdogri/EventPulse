// Scenarios every backend must pass identically (src/limiter.spec.ts: in-memory; test/redis.int-spec.ts: the Lua
// test variant). Time is explicit, so they are deterministic.
import type { Algorithm, Decision, LimitSpec } from '../src/index.js';

export type Driver = (key: string, spec: LimitSpec, cost: number, now: number) => Promise<Decision>;
export type MakeDriver = (algorithm: Algorithm) => Driver;

/** A window-aligned start time (a multiple of every window used here). */
export const T0 = 1_700_000_000_000;

let n = 0;
const key = () => `sc${process.pid}-${Date.now()}-${n++}`;

/** Waiting exactly retryAfterMs makes the same request pass; one ms less does not (when nothing else happens). */
export async function expectRetryExact(d: Driver, k: string, spec: LimitSpec, cost: number, now: number, denied: Decision): Promise<number> {
  expect(denied.allowed).toBe(false);
  expect(denied.retryAfterMs).toBeGreaterThan(0);
  const r = denied.retryAfterMs;
  if (r > 1) expect((await d(k, spec, cost, now + r - 1)).allowed).toBe(false);
  expect((await d(k, spec, cost, now + r)).allowed).toBe(true);
  return now + r;
}

export function defineScenarios(make: MakeDriver) {
  describe('token bucket (rate 10/s, burst 5)', () => {
    const spec = { ratePerS: 10, burst: 5 };
    const d = make('token');

    it('a fresh bucket is full: burst allowed, then denied with an exact Retry-After', async () => {
      const k = key();
      for (let i = 4; i >= 0; i--) expect(await d(k, spec, 1, T0)).toMatchObject({ allowed: true, remaining: i, limit: 5 });
      const no = await d(k, spec, 1, T0);
      expect(no).toMatchObject({ allowed: false, remaining: 0, retryAfterMs: 100, resetMs: 500 });
      await expectRetryExact(d, k, spec, 1, T0, no);
    });

    it('refills at the rate, up to the burst', async () => {
      const k = key();
      for (let i = 0; i < 5; i++) await d(k, spec, 1, T0);
      expect((await d(k, spec, 1, T0 + 250)).remaining).toBe(1); // 2.5 tokens refilled, 1 spent
      expect(await d(k, spec, 1, T0 + 60_000)).toMatchObject({ allowed: true, remaining: 4 }); // capped at the burst
    });

    it('full burst, then exactly the steady rate', async () => {
      const k = key();
      for (let i = 0; i < 5; i++) expect((await d(k, spec, 1, T0)).allowed).toBe(true);
      let allowed = 0;
      for (let t = 10; t <= 2_000; t += 10) if ((await d(k, spec, 1, T0 + t)).allowed) allowed++;
      expect(allowed).toBe(20); // 10/s for 2 s
    });

    it('cost > 1, and cost above the burst is never satisfiable (-1) and changes nothing', async () => {
      const k = key();
      expect(await d(k, spec, 3, T0)).toMatchObject({ allowed: true, remaining: 2 });
      const no = await d(k, spec, 3, T0);
      expect(no).toMatchObject({ allowed: false, retryAfterMs: 100 });
      expect(await d(k, spec, 6, T0)).toMatchObject({ allowed: false, retryAfterMs: -1, remaining: 2 });
      await expectRetryExact(d, k, spec, 3, T0, no);
    });

    it('fractional rates (0.5/s): Retry-After of 2 s per token', async () => {
      const k = key();
      const s = { ratePerS: 0.5, burst: 1 };
      expect((await d(k, s, 1, T0)).allowed).toBe(true);
      const no = await d(k, s, 1, T0 + 1);
      expect(no.retryAfterMs).toBe(1_999);
      await expectRetryExact(d, k, s, 1, T0 + 1, no);
    });

    it('time going back (a failover to an older clock) neither refills nor goes negative', async () => {
      const k = key();
      for (let i = 0; i < 5; i++) await d(k, spec, 1, T0 + 1_000);
      expect(await d(k, spec, 1, T0)).toMatchObject({ allowed: false, remaining: 0, retryAfterMs: 100 });
    });
  });

  describe('fixed window (limit 10 per 1000 ms)', () => {
    const spec = { ratePerS: 10, burst: 1, windowMs: 1_000 };
    const d = make('fixed');

    it('limit per window; Retry-After = the window end; denied requests do not count', async () => {
      const k = key();
      for (let i = 9; i >= 0; i--) expect(await d(k, spec, 1, T0 + 100)).toMatchObject({ allowed: true, remaining: i, limit: 10, resetMs: 900 });
      const no = await d(k, spec, 1, T0 + 100);
      expect(no).toMatchObject({ allowed: false, retryAfterMs: 900 });
      for (let i = 0; i < 5; i++) await d(k, spec, 1, T0 + 500);
      await expectRetryExact(d, k, spec, 1, T0 + 100, no);
      expect((await d(k, spec, 9, T0 + 1_000)).allowed).toBe(true); // the denied ones did not eat the new window
    });

    it('cost > limit is never satisfiable', async () => {
      expect(await d(key(), spec, 11, T0)).toMatchObject({ allowed: false, retryAfterMs: -1 });
    });
  });

  describe('sliding window counter (limit 10 per 1000 ms)', () => {
    const spec = { ratePerS: 10, burst: 1, windowMs: 1_000 };
    const d = make('sliding');

    it('weights the previous window by its overlap; exact Retry-After within the window', async () => {
      const k = key();
      for (let i = 0; i < 10; i++) expect((await d(k, spec, 1, T0 + 500)).allowed).toBe(true);
      // at T0 + 1250: prev 10 x 750/1000 = 7.5, so 2 more fit (9.5), the third does not
      expect((await d(k, spec, 1, T0 + 1_250)).allowed).toBe(true);
      expect((await d(k, spec, 1, T0 + 1_250)).allowed).toBe(true);
      const no = await d(k, spec, 1, T0 + 1_250);
      // allowed again when 10 x (750 - d)/1000 + 3 <= 10, i.e. d = 50 (10 x 700/1000 + 3 = 10)
      expect(no).toMatchObject({ allowed: false, retryAfterMs: 50, resetMs: 750 });
      await expectRetryExact(d, k, spec, 1, T0 + 1_250, no);
    });

    it('Retry-After in the next window when the current one is full by itself', async () => {
      const k = key();
      for (let i = 0; i < 10; i++) await d(k, spec, 1, T0 + 200);
      const no = await d(k, spec, 1, T0 + 300);
      expect(no.retryAfterMs).toBeGreaterThan(700); // past the window end (T0 + 1000)
      await expectRetryExact(d, k, spec, 1, T0 + 300, no);
    });

    it('cost > limit is never satisfiable', async () => {
      expect(await d(key(), spec, 11, T0)).toMatchObject({ allowed: false, retryAfterMs: -1 });
    });
  });

  describe('sliding log (limit 10 per 1000 ms, exact)', () => {
    const spec = { ratePerS: 10, burst: 1, windowMs: 1_000 };
    const d = make('sliding-log');

    it('never more than the limit in any window; Retry-After = when the oldest needed entry leaves', async () => {
      const k = key();
      for (let i = 0; i < 10; i++) expect((await d(k, spec, 1, T0 + i * 50)).allowed).toBe(true);
      const no = await d(k, spec, 1, T0 + 600);
      expect(no).toMatchObject({ allowed: false, retryAfterMs: 400, resetMs: 400 });
      await expectRetryExact(d, k, spec, 1, T0 + 600, no);
      const no3 = await d(k, spec, 3, T0 + 1_000);
      expect(no3.retryAfterMs).toBe(150); // entries at 50, 100, 150 (relative) must leave: 150 + 1000 - 1000
      await expectRetryExact(d, k, spec, 3, T0 + 1_000, no3);
    });

    it('cost > limit is never satisfiable', async () => {
      expect(await d(key(), spec, 11, T0)).toMatchObject({ allowed: false, retryAfterMs: -1 });
    });
  });

  describe('fixed-window boundary (PRD: the 2x burst)', () => {
    it('fixed window admits 2 x limit within 2 ms across a boundary; token bucket, sliding window and log do not', async () => {
      const out: Record<string, number> = {};
      for (const [alg, spec] of [
        ['fixed', { ratePerS: 10, burst: 10, windowMs: 1_000 }],
        ['sliding', { ratePerS: 10, burst: 10, windowMs: 1_000 }],
        ['sliding-log', { ratePerS: 10, burst: 10, windowMs: 1_000 }],
        ['token', { ratePerS: 10, burst: 10 }],
      ] as const) {
        const d = make(alg);
        const k = key();
        let allowed = 0;
        for (let i = 0; i < 20; i++) if ((await d(k, spec, 1, T0 + 999)).allowed) allowed++; // last ms of a window
        for (let i = 0; i < 20; i++) if ((await d(k, spec, 1, T0 + 1_001)).allowed) allowed++; // first ms of the next
        out[alg] = allowed;
      }
      expect(out.fixed).toBe(20); // 2 x limit in 2 ms
      expect(out.token).toBe(10); // burst + rate x 2 ms = 10.02
      expect(out.sliding).toBe(10);
      expect(out['sliding-log']).toBe(10);
    });
  });
}
