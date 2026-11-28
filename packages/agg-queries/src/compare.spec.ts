import fc from 'fast-check';
import { compareAggs, floatEqual, formatDiffs } from './compare.js';
import { isoFromCh, normalize } from './sources.js';
import type { AggRow } from './sources.js';

const row = (o: Partial<AggRow> = {}): AggRow => ({ type: 'click', windowStart: '2026-11-28T10:03:00.000Z', cnt: 2, valueCnt: 2, sum: 3.5, min: 1, max: 2.5, maxReceivedAt: '2026-11-28T10:20:00.000Z', ...o });

describe('compareAggs', () => {
  it('equal sets are equal, whatever the order', () => {
    const a = [row(), row({ windowStart: '2026-11-28T10:04:00.000Z' })];
    const r = compareAggs(a, [...a].reverse());
    expect(r).toMatchObject({ equal: true, matched: 2, diffs: [] });
  });

  it('reports missing, extra and value differences', () => {
    const r = compareAggs([row(), row({ type: 'view' })], [row({ cnt: 3, sum: 4 }), row({ type: 'buy' })]);
    expect(r.equal).toBe(false);
    expect(r.diffs.map((d) => [d.kind, d.type])).toEqual([['extra', 'buy'], ['value', 'click'], ['missing', 'view']]);
    expect(r.diffs[1].fields).toEqual([{ field: 'cnt', left: 2, right: 3 }, { field: 'sum', left: 3.5, right: 4 }]);
    expect(formatDiffs(r, { left: 'reference', right: 'path-a' })).toContain('differs:            click @ 2026-11-28T10:03:00.000Z: cnt 2 vs 3, sum 3.5 vs 4');
  });

  it('min / max: null only equals null', () => {
    expect(compareAggs([row({ min: null })], [row({ min: 0 })]).diffs[0].fields).toEqual([{ field: 'min', left: null, right: 0 }]);
    expect(compareAggs([row({ min: null, max: null, valueCnt: 0, sum: 0 })], [row({ min: null, max: null, valueCnt: 0, sum: 0 })]).equal).toBe(true);
  });

  it('sums within the relative tolerance are equal; tolerance 0 is exact', () => {
    expect(compareAggs([row({ sum: 0.1 + 0.2 })], [row({ sum: 0.3 })]).equal).toBe(true);
    expect(compareAggs([row({ sum: 0.1 + 0.2 })], [row({ sum: 0.3 })], { tolerance: 0 }).equal).toBe(false);
    expect(floatEqual(1e12, 1e12 + 1, 1e-9)).toBe(true);
    expect(floatEqual(1, 1.001, 1e-9)).toBe(false);
  });

  it('a source with two rows for one window is a bug, not a difference', () => {
    expect(() => compareAggs([row(), row()], [])).toThrow(/two rows/);
  });

  it('comparing a set with itself is always equal (property)', () => {
    const arb = fc.uniqueArray(fc.record({ type: fc.constantFrom('a', 'b', 'c'), minute: fc.integer({ min: 0, max: 59 }), cnt: fc.nat(), sum: fc.double({ noNaN: true, noDefaultInfinity: true }) }), { selector: (r) => `${r.type}${r.minute}` });
    fc.assert(
      fc.property(arb, (xs) => {
        const rows = xs.map((x) => row({ type: x.type, windowStart: new Date(Date.UTC(2026, 10, 28, 10, x.minute)).toISOString(), cnt: x.cnt, sum: x.sum }));
        return compareAggs(rows, [...rows].reverse(), { tolerance: 0 }).equal;
      }),
    );
  });
});

describe('row normalization', () => {
  it('ClickHouse UTC date-times become ISO with Z; 64-bit counts (quoted) become numbers', () => {
    expect(isoFromCh('2026-11-28 10:03:00')).toBe('2026-11-28T10:03:00.000Z');
    expect(isoFromCh('2026-11-28 10:20:00.125')).toBe('2026-11-28T10:20:00.125Z');
    expect(normalize({ type: 'x', window_start: '2026-11-28 10:03:00', cnt: '2', value_cnt: '0', sum_value: 0, min_value: null, max_value: null, max_received_at: '2026-11-28 10:20:00.000' })).toEqual({
      type: 'x', windowStart: '2026-11-28T10:03:00.000Z', cnt: 2, valueCnt: 0, sum: 0, min: null, max: null, maxReceivedAt: '2026-11-28T10:20:00.000Z',
    });
  });
});
