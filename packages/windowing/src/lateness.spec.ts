// Fire / evict boundaries and the late classification of the engine (S4-F3).
import { WindowEngine } from './engine.js';
import { parseWindowSpecs } from './windows.js';

const MIN = 60_000;
const T = Date.parse('2026-11-28T00:00:00Z');
const L = 2 * MIN;
const ev = (ts: number, value = 1, type = 'x') => ({ tenantId: 't', eventId: `e${ts}-${type}`, type, occurredAtMs: ts, receivedAtMs: ts, value, hasValue: true });

describe('fire and evict', () => {
  const one = parseWindowSpecs('1m:60000:60000');

  it('fires at end == watermark (inclusive), not at end - 1', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 30_000));
    expect(e.advance(T + MIN - 1).fired).toEqual([]);
    const r = e.advance(T + MIN);
    expect(r.fired.map((x) => [x.windowStart, x.cnt, x.fired])).toEqual([[T, 1, true]]);
    expect(e.advance(T + MIN).fired).toEqual([]); // fires once
  });

  it('keeps a fired window until end + lateness, evicts at end + lateness == watermark with its final aggregate', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 30_000, 2));
    e.advance(T + MIN);
    e.onEvent(ev(T + 40_000, 5), T + MIN + 10_000); // late within lateness: merged into the fired window
    expect(e.advance(T + MIN + L - 1).evicted).toEqual([]);
    const r = e.advance(T + MIN + L);
    expect(r.evicted.map((x) => [x.windowStart, x.cnt, x.sum, x.fired])).toEqual([[T, 2, 7, true]]);
    expect(e.state.size).toBe(0);
  });

  it('lateness 0: fired and evicted in the same advance; a jump far ahead fires before it evicts', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: 0 });
    e.onEvent(ev(T + 1));
    const r = e.advance(T + 10 * MIN);
    expect([r.fired.length, r.evicted.length]).toEqual([1, 1]);
  });

  it('counters: fired / evicted per window, open windows go down when fired', () => {
    const e = new WindowEngine(0, parseWindowSpecs(), { allowedLatenessMs: L });
    e.onEvent(ev(T + 30_000));
    expect(e.stats().openByWindow).toEqual({ '1m': 1, '1h': 1, '5m_s1m': 5 });
    e.advance(T + MIN);
    expect(e.firedByWindow).toEqual({ '1m': 1, '5m_s1m': 1 }); // [T-4m, T+1m) also ends at T + 1m
    expect(e.stats().openByWindow).toMatchObject({ '1m': 0, '5m_s1m': 4 });
  });
});

describe('late classification', () => {
  const specs = parseWindowSpecs();
  // An event at T+6:50 when the watermark is at T+9:50: its 1m window [6:00, 7:00) ended 2:50 ago (> lateness),
  // its 5m windows start 2:00 .. 6:00 (ends 7:00 .. 11:00), its 1h window [0:00, 1:00) is open.
  const W = T + 9 * MIN + 50_000;

  it.each([
    ['on time (window still open)', T + 9 * MIN + 55_000, [], []],
    ['5 s behind the watermark, its 1m window still open', W - 5_000, [], []],
    // its 1m window [8:00, 9:00) and its 5m window [4:00, 9:00) both ended before 9:50, within the 2 min lateness
    ['1 min behind: 1m and one 5m window fired but within lateness', W - MIN, [], ['1m', '5m_s1m']],
    ['3 min behind: 1m rejected, one 5m window rejected, 1h accepted', W - 3 * MIN, ['1m', '5m_s1m'], ['5m_s1m']],
    ['1 h behind: every window beyond the lateness', W - 60 * MIN, ['1h', '1m', '5m_s1m'], []],
  ])('%s', (_name, ts, beyond, lateAccepted) => {
    const e = new WindowEngine(0, specs, { allowedLatenessMs: L });
    const r = e.onEvent(ev(ts), W);
    expect([...r.beyondWindows].sort()).toEqual(beyond);
    expect([...r.lateAcceptedWindows].sort()).toEqual(lateAccepted);
    expect(r.latenessMs).toBe(W - ts);
  });

  it('a window late beyond the policy is NOT updated: onEvent advances first, so it is evicted with its final built', () => {
    const e = new WindowEngine(0, parseWindowSpecs('1m:60000:60000'), { allowedLatenessMs: L });
    e.onEvent(ev(T + 1_000, 1));
    const r = e.onEvent(ev(T + 2_000, 100), T + MIN + L);
    expect(r).toMatchObject({ assigned: 0, beyondWindows: ['1m'] });
    expect(e.snapshot()).toEqual([]);
    expect(e.pending.list().map((x) => [x.kind, x.cnt, x.sum, x.isFinal])).toEqual([['final', 1, 1, true]]);
  });

  it('3 min late: merged into the windows that accept it, and only those', () => {
    const e = new WindowEngine(0, specs, { allowedLatenessMs: L });
    const r = e.onEvent(ev(W - 3 * MIN, 4), W);
    // 1h: 1 window; 5m: starts 3:00..6:00 accepted (ends 8:00..11:00; end + 2m > 9:50), 2:00 rejected
    expect(r.assigned).toBe(1 + 4);
    expect(e.snapshot({ window: '5m_s1m' }).map((x) => (x.windowStart - T) / MIN)).toEqual([3, 4, 5, 6]);
    expect(e.snapshot({ window: '1m' })).toEqual([]);
  });

  it('before the watermark is known (-Infinity) nothing is late', () => {
    const r = new WindowEngine(0, specs, { allowedLatenessMs: L }).onEvent(ev(0));
    expect(r).toMatchObject({ beyondWindows: [], lateAcceptedWindows: [], latenessMs: null });
  });
});
