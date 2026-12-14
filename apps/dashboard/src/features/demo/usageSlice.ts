import { createSlice, type PayloadAction } from '@reduxjs/toolkit';
import type { WireUsage } from '@eventpulse/realtime-protocol';
import type { ConnectionState } from '../../realtime/connection';
import {
  framesFlushed,
  realtimeStopped,
  tenantUnwatched,
  tenantWatched,
  watchedStateChanged,
} from '../realtime/realtimeActions';

// The live `usage` channel (protocol §4.7), per tenant: accepted / rate-limited / payload-rejected per second, oldest
// first, never more than the snapshot's `window_s` seconds. SELF is the signed-in tenant; the others are the tenants
// the Demo view watches (their labels; keys are in tenantKeys, never here), each with its connection's phase.

export const SELF = '';

export interface TenantUsage {
  windowS: number;
  rows: WireUsage[];
  resyncing: boolean;
}

export interface WatchedTenant {
  label: string;
  phase: ConnectionState['phase'];
  stopReason?: ConnectionState['stopReason'];
}

export interface UsageState {
  byTenant: Record<string, TenantUsage>;
  /** watched tenants, in the order they were added */
  watched: WatchedTenant[];
}

const DEFAULT_WINDOW_S = 120;
const empty = (): TenantUsage => ({ windowS: DEFAULT_WINDOW_S, rows: [], resyncing: false });
const initialState: UsageState = { byTenant: {}, watched: [] };

export const usageSlice = createSlice({
  name: 'usage',
  initialState,
  reducers: {},
  extraReducers: (b) => {
    b.addCase(framesFlushed, (state, { payload }) => {
      for (const batch of payload.batches) {
        if (batch.channel !== 'usage') continue;
        const t = (state.byTenant[batch.tenant ?? SELF] ??= empty());
        if (batch.snapshot) {
          t.windowS = batch.snapshot.window_s;
          t.rows = [...batch.snapshot.data].sort((a, b) => a.ts - b.ts);
        }
        if (batch.removes.length) {
          const gone = new Set(batch.removes);
          t.rows = t.rows.filter((r) => !gone.has(r.key));
        }
        if (batch.upserts.length) {
          const byKey = new Map(t.rows.map((r) => [r.key, r] as const));
          for (const r of batch.upserts) byKey.set(r.key, r);
          t.rows = [...byKey.values()].sort((a, b) => a.ts - b.ts);
        }
        if (t.rows.length > t.windowS) t.rows.splice(0, t.rows.length - t.windowS);
        if (batch.resyncing !== undefined) t.resyncing = batch.resyncing;
      }
    });
    b.addCase(tenantWatched, (state, { payload }: PayloadAction<{ label: string }>) => {
      if (!state.watched.some((w) => w.label === payload.label))
        state.watched.push({ label: payload.label, phase: 'idle' });
    });
    b.addCase(tenantUnwatched, (state, { payload }) => {
      state.watched = state.watched.filter((w) => w.label !== payload.label);
      delete state.byTenant[payload.label];
    });
    b.addCase(watchedStateChanged, (state, { payload }) => {
      const w = state.watched.find((x) => x.label === payload.label);
      if (!w) return;
      w.phase = payload.phase;
      if (payload.stopReason) w.stopReason = payload.stopReason;
      else delete w.stopReason;
    });
    // the data goes with the connections; the watched list stays (the keys are still in the tab)
    b.addCase(realtimeStopped, (state) => ({
      byTenant: {},
      watched: state.watched.map((w) => ({ label: w.label, phase: 'idle' as const })),
    }));
  },
  selectors: {
    selectUsageOf: (s, tenant: string = SELF): TenantUsage | undefined => s.byTenant[tenant],
    selectWatched: (s) => s.watched,
  },
});

export const { selectUsageOf, selectWatched } = usageSlice.selectors;
