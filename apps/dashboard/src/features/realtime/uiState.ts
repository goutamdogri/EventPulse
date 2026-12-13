import { createSelector } from '@reduxjs/toolkit';
import { shallowEqual } from 'react-redux';
import { OFFLINE_HEARTBEATS, dataAgeS, uiState, type UiState } from '@eventpulse/realtime-protocol';
import type { RootState } from '../../app/store';
import { seriesKey } from '../series/seriesSlice';

// What a series (or a whole subscription) shows: the protocol's one rule, `uiState` (protocol §9.2), fed from the
// store. Recomputed on every 500 ms clock tick, because data age grows without frames; the result is compared by
// value, so a badge re-renders only when its state, its age (to 0.1 s) or its "since" changes.

export interface SeriesUi {
  state: UiState;
  /** seconds since the newest data, to 0.1 s; null when there is no data */
  ageS: number | null;
  /** stalled: the last probe seen; no_new_data: the subscription's last data; offline: the last frame (gateway ms) */
  since: number | null;
}

export interface UiTarget {
  sub: string;
  /** one series of the subscription; omitted: the subscription as a whole */
  type?: string;
}

/**
 * The inputs shared by every series. While the connection is not open (reconnecting, waiting to retry) nothing can be
 * live, so the time since the last frame counts as infinite: offline at once, not after 2 heartbeats.
 */
const selectBase = createSelector(
  [
    (s: RootState) => s.connection.phase,
    (s: RootState) => s.connection.running,
    (s: RootState) => s.connection.heartbeatMs,
    (s: RootState) => s.status.gatewayNow,
    (s: RootState) => s.status.sinceLastFrameMs,
    (s: RootState) => s.status.pipeline,
    (s: RootState) => s.status.lastProbeAt,
  ],
  (phase, running, heartbeatMs, now, sinceLastFrameMs, pipeline, lastProbeAt) => ({
    connected: running && phase === 'open',
    heartbeatMs,
    now,
    sinceLastFrameMs: running && phase === 'open' ? sinceLastFrameMs : Number.POSITIVE_INFINITY,
    pipeline,
    lastProbeAt,
  }),
);

/** A selector per component (use with useMemo): `(state, target) => SeriesUi`. */
export const makeSelectUiState = () =>
  createSelector(
    [
      selectBase,
      (s: RootState, t: UiTarget) =>
        t.type === undefined ? s.series.subs[t.sub]?.dts : s.series.entities[seriesKey(t.sub, t.type)]?.dts,
      (s: RootState, t: UiTarget) => s.status.idle[t.sub],
    ],
    (b, newestDts, idleSince): SeriesUi => {
      const dts = newestDts || undefined; // 0 = no data yet
      const state = uiState({
        now: b.now,
        sinceLastFrameMs: b.sinceLastFrameMs,
        heartbeatMs: b.heartbeatMs,
        pipeline: b.pipeline,
        newestDts: dts,
        idle: idleSince !== undefined,
      });
      const ageS = dts !== undefined && b.now ? Math.round(dataAgeS(b.now, dts) * 10) / 10 : null;
      const since =
        state === 'stalled'
          ? b.lastProbeAt
          : state === 'no_new_data'
            ? (idleSince ?? null)
            : state === 'offline' && Number.isFinite(b.sinceLastFrameMs)
              ? b.now - b.sinceLastFrameMs
              : null;
      return { state, ageS, since };
    },
    { memoizeOptions: { resultEqualityCheck: shallowEqual } },
  );

/** What the banner says, by priority: no access, reconnecting, pipeline stalled / lagging / unknown. null: nothing. */
export type Banner =
  | { kind: 'no_access'; reason: 'forbidden' | 'bad_key' }
  | { kind: 'reconnecting'; retryInMs: number | null; attempt: number }
  | { kind: 'offline' }
  | { kind: 'stalled'; since: number | null }
  | { kind: 'lagging' }
  | { kind: 'unknown' };

export const selectBanner = createSelector(
  [(s: RootState) => s.connection, selectBase],
  (c, b): Banner | null => {
    if (!c.running) return null;
    if (c.phase === 'stopped' && c.stopReason) return { kind: 'no_access', reason: c.stopReason };
    if (c.phase === 'backoff') return { kind: 'reconnecting', retryInMs: c.retryInMs ?? null, attempt: c.attempt };
    if (c.phase !== 'open') return c.attempt > 0 ? { kind: 'reconnecting', retryInMs: null, attempt: c.attempt } : null;
    if (b.sinceLastFrameMs > OFFLINE_HEARTBEATS * b.heartbeatMs) return { kind: 'offline' };
    if (b.pipeline === 'stalled') return { kind: 'stalled', since: b.lastProbeAt };
    if (b.pipeline === 'lagging') return { kind: 'lagging' };
    if (b.pipeline === 'unknown') return { kind: 'unknown' };
    return null;
  },
  { memoizeOptions: { resultEqualityCheck: shallowEqual } },
);
