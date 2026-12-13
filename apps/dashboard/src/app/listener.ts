import { createListenerMiddleware } from '@reduxjs/toolkit';
import type { AppDispatch, RootState } from './store';
import { keyRejected, signedOut } from '../features/auth/authSlice';
import { credentials } from '../services/credentials';
import { api } from '../services/api';

// Cross-slice reactions live here (Redux style guide: side effects in middleware, not in components or reducers).
// Features add theirs with startAppListening (step 2: close codes; step 5: alert-history invalidation).
export const listenerMiddleware = createListenerMiddleware();

export const startAppListening = listenerMiddleware.startListening.withTypes<RootState, AppDispatch>();

// A rejected key, or signing out: forget the key and every cached response of that tenant.
startAppListening({
  actionCreator: keyRejected,
  effect: (_action, { dispatch }) => {
    credentials.clear();
    dispatch(api.util.resetApiState());
  },
});
startAppListening({
  actionCreator: signedOut,
  effect: (_action, { dispatch }) => {
    credentials.clear();
    dispatch(api.util.resetApiState());
  },
});
