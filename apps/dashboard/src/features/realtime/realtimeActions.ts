import { createAction } from '@reduxjs/toolkit';
import type { IdleFrame, StatusFrame, WireAlert, WireCell, WireUsage } from '@eventpulse/realtime-protocol';
import type { ConnectionState } from '../../realtime/connection';
import type { SubscribeSpec } from '../../realtime/transport';

// The stream's actions (dashboard plan step 2). Data frames never dispatch one by one: they reach the store as one
// `realtime/framesFlushed` per animation frame, at most 10 per second. Rare events (connection state, status, idle)
// dispatch as they happen. Every payload is plain, serializable data.

/** Open the realtime connection (the app shell, once there is a key). */
export const realtimeStarted = createAction('realtime/start');
/** Close it (sign out, a rejected key, leaving the shell). */
export const realtimeStopped = createAction('realtime/stop');
/** A view needs this subscription (ref-counted by id in the middleware). */
export const subscribed = createAction<SubscribeSpec>('realtime/subscribe');
export const unsubscribed = createAction<{ id: string }>('realtime/unsubscribe');
/** The last user of a subscription left and the middleware dropped it: its data leaves the store. */
export const subscriptionEnded = createAction<{ id: string }>('realtime/subscriptionEnded');

export const connectionChanged = createAction<ConnectionState>('realtime/connectionChanged');
export const statusReceived = createAction<{ frame: StatusFrame; receivedAt: number }>('realtime/statusReceived');
export const idleReceived = createAction<IdleFrame>('realtime/idleReceived');

/** One subscription's share of a flush. Applied in this order: snapshot, removes, upserts. */
export type SubBatch =
  | (BatchBase<WireCell> & {
      channel: 'aggregates';
      snapshot?: {
        data: WireCell[];
        window: string;
        metric: string;
        top?: string[];
        truncated: boolean;
        reason?: string;
      };
      /** a `top_changed` update: the new top list */
      top?: string[];
    })
  | (BatchBase<WireAlert> & { channel: 'alerts'; snapshot?: { data: WireAlert[]; recent_ms: number; reason?: string } })
  | (BatchBase<WireUsage> & { channel: 'usage'; snapshot?: { data: WireUsage[]; window_s: number; reason?: string } });

interface BatchBase<Row> {
  sub: string;
  /** rows by key, latest wins (the browser's own conflation) */
  upserts: Row[];
  removes: string[];
  /** set when the waiting-for-a-snapshot state changed during this batch */
  resyncing?: boolean;
  /** newest `dts` seen in this batch (aggregates), for data age */
  newestDts?: number;
}

export interface FlushPayload {
  /** local time of the newest frame in the batch */
  receivedAt: number;
  batches: SubBatch[];
}

export const framesFlushed = createAction<FlushPayload>('realtime/framesFlushed');

/** Twice a second, so data age keeps growing when no data comes. Gateway clock, from the core's ClockOffset. */
export const clockTicked = createAction<{ gatewayNow: number; offsetMs: number; sinceLastFrameMs: number }>(
  'clock/ticked',
);
