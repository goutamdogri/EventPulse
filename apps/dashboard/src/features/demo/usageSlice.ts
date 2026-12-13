import { createSlice } from '@reduxjs/toolkit';
import type { WireUsage } from '@eventpulse/realtime-protocol';
import { framesFlushed, realtimeStopped } from '../realtime/realtimeActions';

// The live `usage` channel (protocol §4.7): accepted / rate-limited / payload-rejected per second, oldest first,
// never more than the snapshot's `window_s` seconds. Step 6 keys it by tenant when the switcher exists.

export interface UsageState {
  windowS: number;
  rows: WireUsage[];
  resyncing: boolean;
}

const DEFAULT_WINDOW_S = 300;
const initialState: UsageState = { windowS: DEFAULT_WINDOW_S, rows: [], resyncing: false };

export const usageSlice = createSlice({
  name: 'usage',
  initialState,
  reducers: {},
  extraReducers: (b) => {
    b.addCase(framesFlushed, (state, { payload }) => {
      for (const batch of payload.batches) {
        if (batch.channel !== 'usage') continue;
        if (batch.snapshot) {
          state.windowS = batch.snapshot.window_s;
          state.rows = [...batch.snapshot.data].sort((a, b) => a.ts - b.ts);
        }
        if (batch.removes.length) {
          const gone = new Set(batch.removes);
          state.rows = state.rows.filter((r) => !gone.has(r.key));
        }
        if (batch.upserts.length) {
          const byKey = new Map(state.rows.map((r) => [r.key, r] as const));
          for (const r of batch.upserts) byKey.set(r.key, r);
          state.rows = [...byKey.values()].sort((a, b) => a.ts - b.ts);
        }
        if (state.rows.length > state.windowS) state.rows.splice(0, state.rows.length - state.windowS);
        if (batch.resyncing !== undefined) state.resyncing = batch.resyncing;
      }
    });
    b.addCase(realtimeStopped, () => initialState);
  },
  selectors: {
    selectUsageRows: (s) => s.rows,
    selectUsageWindowS: (s) => s.windowS,
  },
});

export const { selectUsageRows, selectUsageWindowS } = usageSlice.selectors;
