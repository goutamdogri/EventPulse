import { createListenerMiddleware, isAnyOf } from '@reduxjs/toolkit';
import type { AppDispatch, RootState } from './store';
import { keyRejected, signedOut } from '../features/auth/authSlice';
import { credentials } from '../services/credentials';
import { api } from '../services/api';
import { realtimeStopped } from '../features/realtime/realtimeActions';

// Cross-slice reactions live here (Redux style guide: side effects in middleware, not in components or reducers).
// Features add theirs with startAppListening (step 2: close codes; step 5: alert-history invalidation).
export const listenerMiddleware = createListenerMiddleware();

export const startAppListening = listenerMiddleware.startListening.withTypes<RootState, AppDispatch>();

// A rejected key, or signing out: close the live connection, forget the key and every cached response of that
// tenant. A revoked key (close 4010) arrives here too: the reconnect's ticket request answers 401, and the base query
// dispatches keyRejected.
startAppListening({
  matcher: isAnyOf(keyRejected, signedOut),
  effect: (_action, { dispatch }) => {
    dispatch(realtimeStopped());
    credentials.clear();
    dispatch(api.util.resetApiState());
  },
});
