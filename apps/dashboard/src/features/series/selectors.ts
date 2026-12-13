import { createSelector } from '@reduxjs/toolkit';
import type { RootState } from '../../app/store';
import { seriesSelectors, seriesKey, type Series } from './seriesSlice';

// Derived series data. Parameterised selectors are factories: a component makes its own with useMemo, so two charts
// never thrash one shared cache (Reselect usage guide). Every output keeps its identity until its input changed.

const selectSeriesState = (s: RootState) => s.series;

export const selectSeriesById = (s: RootState, key: string): Series | undefined =>
  seriesSelectors.selectById(selectSeriesState(s), key);

/** uPlot's data format for one series. */
export type Columns = readonly [t: readonly number[], v: readonly (number | null)[]];
const EMPTY_COLUMNS: Columns = [[], []];

/** `[t[], v[]]` of one series; the same reference until that series changed. */
export const makeSelectSeriesColumns = () =>
  createSelector([selectSeriesById], (s): Columns => (s ? [s.t, s.v] : EMPTY_COLUMNS));

/** Every series of one subscription, in the order the entity adapter keeps them. */
export const makeSelectSeriesOfSub = () =>
  createSelector(
    [(s: RootState) => s.series.entities, (s: RootState) => s.series.ids, (_: RootState, sub: string) => sub],
    (entities, ids, sub) => ids.map((id) => entities[id]!).filter((x) => x.sub === sub),
  );

const lastValue = (s: Series) => {
  for (let i = s.v.length - 1; i >= 0; i--) if (s.v[i] !== null) return s.v[i]!;
  return 0;
};

/**
 * The types of a subscription, busiest first: the gateway's `top` list when it sent one, otherwise ordered by the
 * latest value. Returns the same array until the order changes.
 */
export const makeSelectTopTypes = () => {
  const selectOfSub = makeSelectSeriesOfSub();
  return createSelector(
    [selectOfSub, (s: RootState, sub: string) => s.series.subs[sub]?.top],
    (series, top) => (top ? [...top] : [...series].sort((a, b) => lastValue(b) - lastValue(a)).map((s) => s.type)),
    {
      memoizeOptions: {
        resultEqualityCheck: (a: string[], b: string[]) => a.length === b.length && a.every((x, i) => x === b[i]),
      },
    },
  );
};

export { seriesKey };
