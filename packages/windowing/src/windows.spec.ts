import { WINDOW_SPECS, alignDown, isTumbling, validateSpec, windowSpec, windowsPerEvent } from './windows.js';

describe('window specs', () => {
  it('the three Stage 4 windows', () => {
    expect(WINDOW_SPECS['1m']).toEqual({ name: '1m', sizeMs: 60_000, slideMs: 60_000 });
    expect(WINDOW_SPECS['1h']).toEqual({ name: '1h', sizeMs: 3_600_000, slideMs: 3_600_000 });
    expect(WINDOW_SPECS['5m_s1m']).toEqual({ name: '5m_s1m', sizeMs: 300_000, slideMs: 60_000 });
    for (const s of Object.values(WINDOW_SPECS)) expect(validateSpec(s)).toBe(s);
  });

  it('5m is an alias of the sliding window; unknown names throw', () => {
    expect(windowSpec('5m').name).toBe('5m_s1m');
    expect(windowSpec('1h').name).toBe('1h');
    expect(() => windowSpec('2m')).toThrow(/unknown window/);
  });

  it('tumbling vs sliding: windows per event', () => {
    expect([isTumbling(WINDOW_SPECS['1m']), windowsPerEvent(WINDOW_SPECS['1m'])]).toEqual([true, 1]);
    expect([isTumbling(WINDOW_SPECS['5m_s1m']), windowsPerEvent(WINDOW_SPECS['5m_s1m'])]).toEqual([false, 5]);
  });

  it('alignDown floors, also before the epoch', () => {
    expect(alignDown(Date.UTC(2026, 10, 28, 10, 7, 59, 999), 60_000)).toBe(Date.UTC(2026, 10, 28, 10, 7));
    expect(alignDown(Date.UTC(2026, 10, 28, 10, 7), 60_000)).toBe(Date.UTC(2026, 10, 28, 10, 7));
    expect(alignDown(-1, 60_000)).toBe(-60_000);
  });

  it('rejects a size that is not a multiple of the slide, or a sub-second slide', () => {
    expect(() => validateSpec({ name: '1m', sizeMs: 90_000, slideMs: 60_000 })).toThrow(/multiple/);
    expect(() => validateSpec({ name: '1m', sizeMs: 1_500, slideMs: 500 })).toThrow(/whole seconds/);
  });
});

import fc from 'fast-check';
import { DEFAULT_PROCESSOR_WINDOWS, assignWindows, parseWindowSpecs, windowStart } from './windows.js';

describe('windowStart', () => {
  const MIN = 60_000;
  const HOUR = 3_600_000;
  const t = (iso: string) => Date.parse(iso);
  it.each([
    ['exactly on the edge', '2026-11-28T10:07:00.000Z', MIN, '2026-11-28T10:07:00.000Z'],
    ['one ms before the edge', '2026-11-28T10:06:59.999Z', MIN, '2026-11-28T10:06:00.000Z'],
    ['last ms of the window', '2026-11-28T10:07:59.999Z', MIN, '2026-11-28T10:07:00.000Z'],
    ['hour edge', '2026-11-28T11:00:00.000Z', HOUR, '2026-11-28T11:00:00.000Z'],
    ['last ms of the hour', '2026-11-28T10:59:59.999Z', HOUR, '2026-11-28T10:00:00.000Z'],
    ['UTC midnight', '2026-11-28T00:00:00.000Z', HOUR, '2026-11-28T00:00:00.000Z'],
    ['before UTC midnight', '2026-11-27T23:59:59.999Z', MIN, '2026-11-27T23:59:00.000Z'],
    ['leap day', '2028-02-29T23:59:30.000Z', HOUR, '2028-02-29T23:00:00.000Z'],
  ])('%s', (_n, ts, size, start) => {
    expect(windowStart(t(ts), size)).toBe(t(start));
  });

  it('negative (pre-epoch) timestamps: floor, not truncation toward zero', () => {
    expect(windowStart(-1, MIN)).toBe(-MIN);
    expect(windowStart(-MIN, MIN)).toBe(-MIN);
    expect(windowStart(-MIN - 1, MIN)).toBe(-2 * MIN);
    expect(-1 - (-1 % MIN)).toBe(0); // the PRD sketch's ts - ts % size: start 0 > ts, wrong
  });

  it('property: start <= ts < start + size, and start is a multiple of size', () => {
    fc.assert(
      fc.property(fc.integer({ min: -1e13, max: 1e13 }), fc.constantFrom(1000, MIN, HOUR, 300_000), (ts, size) => {
        const s = windowStart(ts, size);
        return s <= ts && ts < s + size && Math.abs(s % size) === 0;
      }),
    );
  });
});

describe('assignWindows', () => {
  const sliding = { name: '5m_s1m', sizeMs: 300_000, slideMs: 60_000 };
  const brute = (ts: number, spec: typeof sliding) => {
    const out: number[] = [];
    // every multiple of the slide in a wide range around ts
    for (let s = windowStart(ts, spec.slideMs) - 2 * spec.sizeMs; s <= ts + spec.sizeMs; s += spec.slideMs) if (s <= ts && ts < s + spec.sizeMs) out.push(s);
    return out.sort((a, b) => b - a);
  };

  it('tumbling: one window', () => {
    expect(assignWindows(Date.parse('2026-11-28T10:07:30Z'), { name: '1m', sizeMs: 60_000, slideMs: 60_000 })).toEqual([Date.parse('2026-11-28T10:07:00Z')]);
  });

  it('5m sliding by 1m: exactly 5 windows, newest first, all containing ts', () => {
    const ts = Date.parse('2026-11-28T10:07:30Z');
    const ws = assignWindows(ts, sliding);
    expect(ws.map((s) => new Date(s).toISOString().slice(11, 16))).toEqual(['10:07', '10:06', '10:05', '10:04', '10:03']);
  });

  it('property: equal to brute force (multiplier size / slide), also on edges and before the epoch', () => {
    fc.assert(
      fc.property(fc.oneof(fc.integer({ min: -1e12, max: 1e13 }), fc.integer({ min: -100, max: 100 }).map((k) => k * 60_000)), fc.constantFrom(sliding, { name: 'w', sizeMs: 3_600_000, slideMs: 600_000 }, { name: 't', sizeMs: 60_000, slideMs: 60_000 }), (ts, spec) => {
        const ws = assignWindows(ts, spec);
        expect(ws).toEqual(brute(ts, spec));
        expect(ws).toHaveLength(spec.sizeMs / spec.slideMs);
      }),
    );
  });
});

describe('parseWindowSpecs', () => {
  it('the default is the three Stage 4 windows', () => {
    expect(parseWindowSpecs(DEFAULT_PROCESSOR_WINDOWS).map((s) => s.name)).toEqual(['1m', '1h', '5m_s1m']);
    expect(parseWindowSpecs()).toEqual(parseWindowSpecs(DEFAULT_PROCESSOR_WINDOWS));
  });
  it.each([['1m:60000'], ['1m:60000:60000,1m:60000:60000'], ['x:90000:60000'], [''], ['a-b:60000:60000']])('rejects %j', (s) => {
    expect(() => parseWindowSpecs(s)).toThrow();
  });
});
