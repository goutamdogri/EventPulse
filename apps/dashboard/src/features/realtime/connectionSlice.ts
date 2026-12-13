import { createSlice } from '@reduxjs/toolkit';
import { DEFAULT_HEARTBEAT_MS } from '@eventpulse/realtime-protocol';
import type { ConnectionState } from '../../realtime/connection';
import { connectionChanged, realtimeStopped } from './realtimeActions';

// The realtime connection's lifecycle, as the core reports it (rare events: dispatched as they happen).

export interface ConnectionSliceState extends ConnectionState {
  /** the middleware has a connection (start was dispatched and stop was not) */
  running: boolean;
}

const initialState: ConnectionSliceState = {
  running: false,
  phase: 'idle',
  transport: 'ws',
  attempt: 0,
  heartbeatMs: DEFAULT_HEARTBEAT_MS,
};

export const connectionSlice = createSlice({
  name: 'connection',
  initialState,
  reducers: {},
  extraReducers: (b) => {
    b.addCase(connectionChanged, (state, { payload }) => ({ ...payload, running: true }));
    b.addCase(realtimeStopped, () => initialState);
  },
  selectors: {
    selectConnection: (s) => s,
    selectPhase: (s) => s.phase,
    selectStopReason: (s) => s.stopReason,
    selectHeartbeatMs: (s) => s.heartbeatMs,
  },
});

export const { selectConnection, selectPhase, selectStopReason, selectHeartbeatMs } = connectionSlice.selectors;
