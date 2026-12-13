import { createSlice } from '@reduxjs/toolkit';
import type { PipelineState } from '@eventpulse/realtime-protocol';
import {
  clockTicked,
  framesFlushed,
  idleReceived,
  realtimeStopped,
  statusReceived,
  subscriptionEnded,
} from './realtimeActions';

// Pipeline status (the gateway's `status` frame), the gateway clock and the idle subscriptions: the inputs of the
// data-age rule (protocol §9.2, step 3). Status arrives every 5 s and on every change; the clock ticks twice a second.

export interface StatusState {
  pipeline: PipelineState | undefined;
  watermarkMs: number | null;
  lastProbeAt: number | null;
  lastRecordAt: number | null;
  draining: boolean;
  freshness: { p50S: number | null; p99S: number | null } | null;
  /** local time of the last status frame */
  statusAt: number | null;
  /** gateway-clock now, as of the last tick */
  gatewayNow: number;
  offsetMs: number;
  /** local ms since the connection last received any frame, as of the last tick */
  sinceLastFrameMs: number;
  /** subscriptions that got `idle` since their last data: sub -> `since` */
  idle: Record<string, number>;
}

const initialState: StatusState = {
  pipeline: undefined,
  watermarkMs: null,
  lastProbeAt: null,
  lastRecordAt: null,
  draining: false,
  freshness: null,
  statusAt: null,
  gatewayNow: 0,
  offsetMs: 0,
  sinceLastFrameMs: 0,
  idle: {},
};

export const statusSlice = createSlice({
  name: 'status',
  initialState,
  reducers: {},
  extraReducers: (b) => {
    b.addCase(statusReceived, (state, { payload: { frame, receivedAt } }) => {
      state.pipeline = frame.pipeline;
      state.watermarkMs = frame.watermark_ms;
      state.lastProbeAt = frame.last_probe_at;
      state.lastRecordAt = frame.last_record_at;
      state.draining = frame.gateway.draining;
      state.freshness = frame.freshness ? { p50S: frame.freshness.p50_s, p99S: frame.freshness.p99_s } : null;
      state.statusAt = receivedAt;
    });
    b.addCase(clockTicked, (state, { payload }) => {
      state.gatewayNow = payload.gatewayNow;
      state.offsetMs = payload.offsetMs;
      state.sinceLastFrameMs = payload.sinceLastFrameMs;
    });
    b.addCase(idleReceived, (state, { payload }) => {
      state.idle[payload.sub] = payload.since;
    });
    b.addCase(framesFlushed, (state, { payload }) => {
      // new data ends a quiet period
      for (const batch of payload.batches) {
        if (batch.sub in state.idle && (batch.snapshot || batch.upserts.length)) delete state.idle[batch.sub];
      }
    });
    b.addCase(subscriptionEnded, (state, { payload }) => {
      delete state.idle[payload.id];
    });
    b.addCase(realtimeStopped, () => initialState);
  },
  selectors: {
    selectPipeline: (s) => s.pipeline,
    selectGatewayNow: (s) => s.gatewayNow,
    selectIdle: (s) => s.idle,
  },
});

export const { selectPipeline, selectGatewayNow, selectIdle } = statusSlice.selectors;
