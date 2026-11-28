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
