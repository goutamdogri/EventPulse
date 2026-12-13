import { combineSlices, configureStore, type Action, type ThunkAction } from '@reduxjs/toolkit';
import { api } from '../services/api';
import { authSlice } from '../features/auth/authSlice';
import { listenerMiddleware } from './listener';
import { actionSanitizer, stateSanitizer } from './sanitize';

// Slices that features inject later (combineSlices(...).inject). Each feature extends this interface:
//   declare module '../../app/store' { interface LazyLoadedSlices extends WithSlice<typeof seriesSlice> {} }
// eslint-disable-next-line @typescript-eslint/no-empty-object-type
export interface LazyLoadedSlices {}

export const rootReducer = combineSlices(api, authSlice).withLazyLoadedSlices<LazyLoadedSlices>();

export type RootState = ReturnType<typeof rootReducer>;

/** A fresh store: one per app, one per test (RTK testing guide). */
export function setupStore(preloadedState?: Partial<RootState>) {
  return configureStore({
    reducer: rootReducer,
    preloadedState,
    middleware: (getDefaultMiddleware) =>
      getDefaultMiddleware().prepend(listenerMiddleware.middleware).concat(api.middleware),
    devTools: import.meta.env.DEV ? { name: 'EventPulse dashboard', actionSanitizer, stateSanitizer } : false,
  });
}

export type AppStore = ReturnType<typeof setupStore>;
export type AppDispatch = AppStore['dispatch'];
export type AppThunk<R = void> = ThunkAction<R, RootState, unknown, Action>;
