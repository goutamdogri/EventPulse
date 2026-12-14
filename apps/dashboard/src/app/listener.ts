import { createListenerMiddleware, isAnyOf } from '@reduxjs/toolkit';
import type { AppDispatch, RootState } from './store';
import { keyRejected, signedOut } from '../features/auth/authSlice';
import { credentials } from '../services/credentials';
import { tenantKeys } from '../services/tenantKeys';
import { api } from '../services/api';
import { framesFlushed, realtimeStopped, tenantUnwatched } from '../features/realtime/realtimeActions';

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
    // the watched tenants' keys go with the signed-in one (signing out forgets every key in the tab)
    for (const label of tenantKeys.labels()) dispatch(tenantUnwatched({ label }));
    tenantKeys.clear();
    credentials.clear();
    dispatch(api.util.resetApiState());
  },
});

/** At most one history refetch per this long, however many alerts resolve. */
export const HISTORY_REFRESH_MS = 5_000;

// An alert resolved on the live channel: the history has a new row. Invalidate it (no polling), debounced: a burst of
// resolves (a deploy, a resync) ends in one refetch, 5 s after the last one. Snapshots are not news: only updates.
startAppListening({
  predicate: (action) =>
    framesFlushed.match(action) &&
    action.payload.batches.some((b) => b.channel === 'alerts' && b.upserts.some((a) => a.transition === 'RESOLVED')),
  effect: async (_action, { cancelActiveListeners, delay, dispatch }) => {
    cancelActiveListeners();
    await delay(HISTORY_REFRESH_MS);
    dispatch(api.util.invalidateTags(['AlertHistory']));
  },
});
