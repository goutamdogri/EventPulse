import { describe, expect, it } from 'vitest';
import { CloseCode } from '@eventpulse/realtime-protocol';
import { Backoff, closeFloorMs } from './backoff';

/** Deterministic uniform [0, 1). */
const seeded = (seed: number) => () => {
  seed = (seed * 1103515245 + 12345) % 2 ** 31;
  return seed / 2 ** 31;
};

describe('Backoff', () => {
  it('full jitter: every delay is within [0, min(cap, base x 2^n)]', () => {
    const b = new Backoff({ baseMs: 500, capMs: 30_000, random: seeded(1) });
    for (let n = 0; n < 12; n++) {
      const d = b.next(0);
      expect(d).toBeGreaterThanOrEqual(0);
      expect(d).toBeLessThanOrEqual(Math.min(30_000, 500 * 2 ** n));
    }
  });

  it('the ceiling grows per failed attempt and stops at the cap', () => {
    const b = new Backoff({ baseMs: 500, capMs: 30_000, random: () => 0.999999 });
    const ds = Array.from({ length: 9 }, () => Math.round(b.next(0)));
    expect(ds).toEqual([500, 1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000]);
  });

  it('a floor from the server is never undercut, and gets up to a second of its own jitter', () => {
    const lo = new Backoff({ random: () => 0 });
    expect(lo.next(0, 5_000)).toBe(5_000);
    const hi = new Backoff({ random: () => 0.999 });
    const d = hi.next(0, 5_000);
    expect(d).toBeGreaterThan(5_000);
    expect(d).toBeLessThan(6_000);
  });

  it('floors follow the close code: slow and policy-like closes back off, others do not', () => {
    expect(closeFloorMs(CloseCode.SLOW)).toBe(5_000);
    for (const c of [CloseCode.POLICY, CloseCode.TOO_BIG, CloseCode.PROTOCOL_ERROR])
      expect(closeFloorMs(c)).toBe(10_000);
    for (const c of [CloseCode.NORMAL, CloseCode.GOING_AWAY, CloseCode.SERVICE_RESTART, CloseCode.REAUTH, undefined]) {
      expect(closeFloorMs(c)).toBe(0);
    }
  });

  it('the attempt counter resets only after a stable connection, so a crash loop never reconnects fast', () => {
    const b = new Backoff({ baseMs: 500, stableMs: 30_000, random: () => 0.999999 });
    b.next(0);
    b.next(0);
    b.next(0); // three failures: the next ceiling is 4 s
    b.connected(10_000);
    expect(Math.round(b.next(15_000))).toBe(4_000); // up 5 s, then closed: still counting
    b.connected(20_000);
    expect(Math.round(b.next(50_000))).toBe(500); // up 30 s: reset
  });

  it('1,000 clients dropped at once spread their reconnects over the window (no wall)', () => {
    const random = seeded(99);
    const delays = Array.from({ length: 1_000 }, () => new Backoff({ baseMs: 500, random }).next(0));
    const buckets = new Array<number>(10).fill(0);
    for (const d of delays) buckets[Math.min(9, Math.floor(d / 50))]!++;
    for (const n of buckets) {
      expect(n).toBeGreaterThan(60); // uniform: 100 per 50 ms bucket
      expect(n).toBeLessThan(140);
    }
    // after a goaway or a slow close the same clients spread over the second after the floor
    const floored = Array.from({ length: 1_000 }, () => new Backoff({ random }).next(0, 5_000));
    expect(Math.min(...floored)).toBeGreaterThanOrEqual(5_000);
    expect(Math.max(...floored) - Math.min(...floored)).toBeGreaterThan(900);
  });
});
