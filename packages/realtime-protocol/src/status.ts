// Data age, connection status and stale data (plan step 6), the client side: one tested rule for the dashboard and
// the test clients, as SeqTracker is for gaps. docs/realtime-protocol.md §9 has the table this implements.
//
// Inputs a client has: the last `status` frame, the newest `dts` of the cells it shows, when it last received ANY
// frame (heartbeats included), and `hello.heartbeat_ms`. Clocks: the browser's clock is not the gateway's, so ages
// are computed on the gateway's clock with an offset estimated from `ts` / `server_time` (ClockOffset).

import type { PipelineState } from './frames.js';

/** The freshness SLO (seconds, S4-F8): data older than STALE_FACTOR x this is shown as stale. */
export const FRESHNESS_SLO_S = 5;
export const STALE_FACTOR = 2;
/** No frame of any kind (heartbeats included) for OFFLINE_HEARTBEATS x heartbeat_ms: the connection is dead. */
export const OFFLINE_HEARTBEATS = 2;

/** What a series or the whole view shows. */
export type UiState = 'live' | 'no_new_data' | 'stale' | 'stalled' | 'lagging' | 'unknown' | 'offline';

export interface UiInput {
  /** Gateway-clock now (local now + ClockOffset.offset). */
  now: number;
  /** Local ms since the last frame of any kind (heartbeat, pong, status, data). */
  sinceLastFrameMs: number;
  heartbeatMs: number;
  /** pipeline of the last status frame; undefined before the first one */
  pipeline: PipelineState | undefined;
  /** newest dts of the data shown; undefined when there is none */
  newestDts: number | undefined;
  /** the subscription got `idle` since its last data frame */
  idle?: boolean;
}

/**
 * offline   no frame for 2 x heartbeat: the connection is dead, whatever the last status said
 * stalled   the pipeline is stalled: values may be correct but are not moving
 * lagging   the gateway is behind its input: values are late
 * unknown   the gateway cannot tell (no pipeline probe seen)
 * stale     the pipeline is live but this data is older than 2 x the freshness SLO and the series is not idle
 * no_new_data  the pipeline is live and the series is idle: the tenant has no new events (not a failure)
 * live      otherwise
 */
export function uiState(i: UiInput): UiState {
  if (i.sinceLastFrameMs > OFFLINE_HEARTBEATS * i.heartbeatMs) return 'offline';
  if (i.pipeline === undefined || i.pipeline === 'unknown') return 'unknown';
  if (i.pipeline === 'stalled') return 'stalled';
  if (i.pipeline === 'lagging') return 'lagging';
  if (i.idle) return 'no_new_data';
  if (i.newestDts !== undefined && dataAgeS(i.now, i.newestDts) > STALE_FACTOR * FRESHNESS_SLO_S) return 'stale';
  return 'live';
}

/** Seconds since dts, never negative (clock estimate error). */
export const dataAgeS = (gatewayNow: number, dts: number): number => Math.max(0, (gatewayNow - dts) / 1000);

/**
 * Estimates gatewayClock - localClock from frames carrying `ts` / `server_time`. A frame is sent at ts and received
 * after a delay >= 0, so ts - receivedAt is at most the true offset; the max over a sliding set of samples is the
 * best estimate (the sample with the least delay).
 */
export class ClockOffset {
  private readonly samples: number[] = [];
  private readonly keep: number;

  // no parameter property: this file is also compiled by the dashboard (erasableSyntaxOnly)
  constructor(keep = 20) {
    this.keep = keep;
  }

  /** offset in ms to add to the local clock; 0 before any sample */
  get offset(): number {
    return this.samples.length ? Math.max(...this.samples) : 0;
  }

  observe(serverTs: number, localReceivedAt: number): void {
    if (!Number.isFinite(serverTs)) return;
    this.samples.push(serverTs - localReceivedAt);
    if (this.samples.length > this.keep) this.samples.shift();
  }
}
