import { combineSlices, configureStore, type Action, type Middleware, type ThunkAction } from '@reduxjs/toolkit';
import { api } from '../services/api';
import { authSlice } from '../features/auth/authSlice';
import { connectionSlice } from '../features/realtime/connectionSlice';
import { statusSlice } from '../features/realtime/statusSlice';
import { seriesSlice } from '../features/series/seriesSlice';
import { alertsSlice } from '../features/alerts/alertsSlice';
import { usageSlice } from '../features/demo/usageSlice';
import { createRealtimeMiddleware, type RealtimeMiddlewareOptions } from '../features/realtime/realtimeMiddleware';
import { listenerMiddleware } from './listener';
import { actionSanitizer, stateSanitizer } from './sanitize';

// Slices that features inject later (combineSlices(...).inject). Each feature extends this interface:
//   declare module '../../app/store' { interface LazyLoadedSlices extends WithSlice<typeof seriesSlice> {} }
// eslint-disable-next-line @typescript-eslint/no-empty-object-type
export interface LazyLoadedSlices {}

// The stream's slices are always there (the realtime middleware dispatches into them from the first frame); view-only
// slices are injected lazily by their features.
export const rootReducer = combineSlices(
  api,
  authSlice,
  connectionSlice,
  statusSlice,
  seriesSlice,
  alertsSlice,
  usageSlice,
).withLazyLoadedSlices<LazyLoadedSlices>();

export type RootState = ReturnType<typeof rootReducer>;

export interface StoreOptions {
  /** fakes for the realtime middleware (tests): transport, rAF, timers, document */
  realtime?: RealtimeMiddlewareOptions;
  /** extra middleware placed first, e.g. an action counter in tests */
  // eslint-disable-next-line @typescript-eslint/no-empty-object-type -- no dispatch extension, any state
  before?: Middleware<{}, unknown>[];
}

/** A fresh store: one per app, one per test (RTK testing guide). */
export function setupStore(preloadedState?: Partial<RootState>, options: StoreOptions = {}) {
  return configureStore({
    reducer: rootReducer,
    preloadedState,
    middleware: (getDefaultMiddleware) => {
      const chain = getDefaultMiddleware()
        .prepend(listenerMiddleware.middleware)
        .concat(api.middleware, createRealtimeMiddleware(options.realtime));
      // test-only extras go first; the cast keeps the chain's dispatch types (thunks), which they do not change
      return (options.before?.length ? chain.prepend(...options.before) : chain) as typeof chain;
    },
    devTools: import.meta.env.DEV ? { name: 'EventPulse dashboard', actionSanitizer, stateSanitizer } : false,
  });
}

export type AppStore = ReturnType<typeof setupStore>;
export type AppDispatch = AppStore['dispatch'];
export type AppThunk<R = void> = ThunkAction<R, RootState, unknown, Action>;
