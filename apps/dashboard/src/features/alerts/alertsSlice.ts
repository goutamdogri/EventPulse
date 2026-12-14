import { createEntityAdapter, createSelector, createSlice, type EntityState } from '@reduxjs/toolkit';
import type { WireAlert } from '@eventpulse/realtime-protocol';
import { framesFlushed, realtimeStopped } from '../realtime/realtimeActions';

// The live `alerts` channel (protocol §4.5): one entity per rule, its current alert state. Firing first, then pending,
// then resolved; newest first within each. A cancelled pending alert (state OK) and a deleted rule (remove) leave.

const RANK: Record<WireAlert['state'], number> = { FIRING: 0, PENDING: 1, RESOLVED: 2, OK: 3 };

export const alertsAdapter = createEntityAdapter<WireAlert, string>({
  selectId: (a) => a.key,
  sortComparer: (a, b) => RANK[a.state] - RANK[b.state] || b.occurred_at - a.occurred_at,
});

export interface AlertsState extends EntityState<WireAlert, string> {
  /** the snapshot's look-back for resolved alerts */
  recentMs: number | null;
  resyncing: boolean;
}

const initialState: AlertsState = alertsAdapter.getInitialState({ recentMs: null, resyncing: false });

export const alertsSlice = createSlice({
  name: 'alerts',
  initialState,
  reducers: {},
  extraReducers: (b) => {
    b.addCase(framesFlushed, (state, { payload }) => {
      for (const batch of payload.batches) {
        if (batch.channel !== 'alerts') continue;
        if (batch.snapshot) {
          alertsAdapter.setAll(
            state,
            batch.snapshot.data.filter((a) => a.state !== 'OK'),
          );
          state.recentMs = batch.snapshot.recent_ms;
        }
        alertsAdapter.removeMany(state, batch.removes);
        alertsAdapter.removeMany(
          state,
          batch.upserts.filter((a) => a.state === 'OK').map((a) => a.key),
        );
        alertsAdapter.upsertMany(
          state,
          batch.upserts.filter((a) => a.state !== 'OK'),
        );
        if (batch.resyncing !== undefined) state.resyncing = batch.resyncing;
      }
    });
    b.addCase(realtimeStopped, () => initialState);
  },
});

export const alertsSelectors = alertsAdapter.getSelectors();

const rootSelectors = alertsAdapter.getSelectors((s: { alerts: AlertsState }) => s.alerts);
/** Every live alert, firing first (the adapter's sort). */
export const selectLiveAlerts = rootSelectors.selectAll;
/** Firing alerts only, for the global banner; the same array until one starts or stops firing. */
export const selectFiringAlerts = createSelector([selectLiveAlerts], (all) => all.filter((a) => a.state === 'FIRING'), {
  memoizeOptions: {
    resultEqualityCheck: (a: WireAlert[], b: WireAlert[]) => a.length === b.length && a.every((x, i) => x === b[i]),
  },
});
