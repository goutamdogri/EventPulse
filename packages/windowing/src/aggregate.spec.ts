import fc from 'fast-check';
import { addEvent, aggIn, aggOut, emptyAgg, mergeAgg } from './aggregate.js';
import type { Agg } from './aggregate.js';

// Values that are multiples of 0.25: float sums are exact in any order (so equality is exact, not approximate).
const value = fc.integer({ min: -4000, max: 4000 }).map((n) => n / 4);
const ev = fc.record({ value, hasValue: fc.boolean(), receivedAt: fc.integer({ min: 0, max: 2e12 }) });
const fold = (es: { value: number; hasValue: boolean; receivedAt: number }[]) => es.reduce((a, e) => addEvent(a, e.value, e.hasValue, e.receivedAt), emptyAgg());
const agg = fc.array(ev, { maxLength: 30 }).map(fold);

describe('Agg', () => {
  it('add: cnt counts everything, sum/min/max only numeric values', () => {
    const a = fold([{ value: 3, hasValue: true, receivedAt: 5 }, { value: 0, hasValue: false, receivedAt: 9 }, { value: -1.5, hasValue: true, receivedAt: 7 }]);
    expect(aggOut(a)).toEqual({ cnt: 3, valueCnt: 2, sum: 1.5, min: -1.5, max: 3, maxReceivedAt: 9, contributions: 3 });
  });

  it('no numeric value: min / max serialize as null, and round-trip', () => {
    const a = fold([{ value: 0, hasValue: false, receivedAt: 1 }]);
    expect(aggOut(a)).toMatchObject({ cnt: 1, valueCnt: 0, sum: 0, min: null, max: null });
    expect(aggIn(aggOut(a))).toEqual(a);
    expect(aggOut(emptyAgg()).maxReceivedAt).toBeNull();
  });

  it('property: merge is associative and commutative, with emptyAgg as identity', () => {
    fc.assert(
      fc.property(agg, agg, agg, (a, b, c) => {
        expect(mergeAgg(a, b)).toEqual(mergeAgg(b, a));
        expect(mergeAgg(mergeAgg(a, b), c)).toEqual(mergeAgg(a, mergeAgg(b, c)));
        expect(mergeAgg(a, emptyAgg())).toEqual(a);
      }),
    );
  });

  it('property: folding the events in any order, or in any split then merged, gives the same Agg', () => {
    fc.assert(
      fc.property(fc.array(ev, { maxLength: 60 }), fc.nat(), fc.integer({ min: 0, max: 60 }), (es, seed, cut) => {
        const shuffled = [...es].sort((x, y) => ((x.value * 31 + x.receivedAt + seed) % 7) - ((y.value * 31 + y.receivedAt + seed) % 7));
        const whole: Agg = fold(es);
        expect(fold(shuffled)).toEqual(whole);
        expect(mergeAgg(fold(es.slice(0, cut)), fold(es.slice(cut)))).toEqual(whole);
      }),
    );
  });
});
