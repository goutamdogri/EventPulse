import { createSlice, type PayloadAction, type WithSlice } from '@reduxjs/toolkit';
import { rootReducer } from '../../app/store';
import type { Metric, Range, WindowChoice } from './range';

// What Explore shows: the range, the types, the metric and the window. Synced both ways with the URL hash
// (exploreUrl.ts), so a link (from an alert, or pasted) opens the same view. Injected when Explore first loads.

export interface ExploreState {
  range: Range;
  /** chosen types; empty: the busiest 8 of the range */
  types: string[];
  metric: Metric;
  window: WindowChoice;
}

export const MAX_TYPES = 8;

export const exploreInitialState: ExploreState = {
  range: { preset: '1h' },
  types: [],
  metric: 'count',
  window: 'auto',
};

export const exploreSlice = createSlice({
  name: 'explore',
  initialState: exploreInitialState,
  reducers: {
    rangeChanged: (s, a: PayloadAction<Range>) => {
      s.range = a.payload;
    },
    typeToggled: (s, a: PayloadAction<string>) => {
      const i = s.types.indexOf(a.payload);
      if (i >= 0) s.types.splice(i, 1);
      else if (s.types.length < MAX_TYPES) s.types.push(a.payload);
    },
    typesCleared: (s) => {
      s.types = [];
    },
    metricChanged: (s, a: PayloadAction<Metric>) => {
      s.metric = a.payload;
    },
    windowChanged: (s, a: PayloadAction<WindowChoice>) => {
      s.window = a.payload;
    },
    /** the whole state from a URL (a link, back / forward) */
    exploreLoaded: (_s, a: PayloadAction<ExploreState>) => a.payload,
  },
  selectors: {
    selectExplore: (s) => s,
  },
});

declare module '../../app/store' {
  // eslint-disable-next-line @typescript-eslint/no-empty-object-type
  interface LazyLoadedSlices extends WithSlice<typeof exploreSlice> {}
}

export const injectedExploreSlice = exploreSlice.injectInto(rootReducer);
export const { selectExplore } = injectedExploreSlice.selectors;
export const { rangeChanged, typeToggled, typesCleared, metricChanged, windowChanged, exploreLoaded } =
  exploreSlice.actions;
