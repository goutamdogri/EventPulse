import { describe, expect, it } from 'vitest';
import { act, screen } from '@testing-library/react';
import type { ConnectionState } from '../../realtime/connection';
import type { PipelineState, WireCell } from '@eventpulse/realtime-protocol';
import { setupStore, type AppStore } from '../../app/store';
import { renderWithProviders } from '../../test/utils';
import { clockTicked, connectionChanged, framesFlushed, idleReceived, statusReceived } from './realtimeActions';
import { makeSelectUiState, selectBanner } from './uiState';
import { liveExtent, extentPath, GAP_MIN_MS } from '../../components/charts/liveExtent';
import { DataAge } from '../../components/status/DataAge';
import { StaleOverlay } from '../../components/status/StaleOverlay';
import { LiveLine } from '../../components/charts/LiveLine';
import { ReconnectBanner } from '../../components/status/ReconnectBanner';
import { ConnectionBadge } from '../../components/status/ConnectionBadge';

// Step 3: every row of protocol §9.2 from store state, the banner's priority, and the "no flat line" geometry.

const T0 = 1_800_000_000_000; // gateway clock
const M = 60_000;
const HB = 15_000;

const open: ConnectionState = { phase: 'open', transport: 'ws', attempt: 0, heartbeatMs: HB, instance: 'g1' };

const cell = (t: string, ws: number, v: number, dts: number): WireCell => ({
  key: `${t}|${ws}`,
  t,
  ws,
  v,
  f: false,
  dts,
});

function data(store: AppStore, dts: number, type = 'click') {
  store.dispatch(
    framesFlushed({
      receivedAt: 0,
      batches: [
        {
          sub: 'agg',
          channel: 'aggregates',
          snapshot: {
            data: [cell(type, dts - 2 * M, 4, dts - M), cell(type, dts - M, 7, dts)],
            window: '1m',
            metric: 'count',
            truncated: false,
          },
          upserts: [],
          removes: [],
          newestDts: dts,
        },
      ],
    }),
  );
}

function status(store: AppStore, pipeline: PipelineState, lastProbeAt: number | null = T0 - 1_000) {
  store.dispatch(
    statusReceived({
      receivedAt: 0,
      frame: {
        type: 'status',
        ts: T0,
        server_time: T0,
        pipeline,
        watermark_ms: null,
        last_probe_at: lastProbeAt,
        last_record_at: null,
        gateway: { instance: 'g1', draining: false },
        freshness: null,
      },
    }),
  );
}

const tick = (store: AppStore, gatewayNow: number, sinceLastFrameMs = 1_000) =>
  store.dispatch(clockTicked({ gatewayNow, offsetMs: 0, sinceLastFrameMs }));

/** A connected store with fresh data and a live pipeline at T0. */
function liveStore() {
  const store = setupStore();
  store.dispatch(connectionChanged(open));
  status(store, 'live');
  data(store, T0 - 2_000);
  tick(store, T0);
  return store;
}

const uiOf = (store: AppStore, type?: string) =>
  makeSelectUiState()(store.getState(), type === undefined ? { sub: 'agg' } : { sub: 'agg', type });

describe('uiState from the store (protocol §9.2, one test per row)', () => {
  it('live: connected, pipeline live, data 2 s old', () => {
    const store = liveStore();
    expect(uiOf(store, 'click')).toEqual({ state: 'live', ageS: 2, since: null });
    expect(uiOf(store).state).toBe('live'); // the subscription as a whole
    expect(selectBanner(store.getState())).toBeNull();
  });

  it('[G40.derive-offline] offline: no frame of any kind for 2 x heartbeat, on an open connection', () => {
    const store = liveStore();
    tick(store, T0 + 31_000, 2 * HB + 1);
    expect(uiOf(store, 'click')).toMatchObject({ state: 'offline', ageS: 33, since: T0 + 31_000 - (2 * HB + 1) });
    expect(selectBanner(store.getState())).toEqual({ kind: 'offline' });
  });

  it('[G40.derive-offline] offline at once while reconnecting (the old values keep their age)', () => {
    const store = liveStore();
    store.dispatch(connectionChanged({ ...open, phase: 'backoff', attempt: 2, retryInMs: 3_000 }));
    expect(uiOf(store, 'click')).toMatchObject({ state: 'offline', ageS: 2, since: null });
    expect(selectBanner(store.getState())).toEqual({ kind: 'reconnecting', retryInMs: 3_000, attempt: 2 });
  });

  it('unknown: no status yet, or pipeline unknown', () => {
    const store = setupStore();
    store.dispatch(connectionChanged(open));
    data(store, T0 - 2_000);
    tick(store, T0);
    expect(uiOf(store, 'click').state).toBe('unknown'); // no status frame yet: no banner either
    expect(selectBanner(store.getState())).toBeNull();
    status(store, 'unknown');
    expect(uiOf(store, 'click').state).toBe('unknown');
    expect(selectBanner(store.getState())).toEqual({ kind: 'unknown' });
  });

  it('[G40.derive-stalled] stalled: says since the last probe', () => {
    const store = liveStore();
    status(store, 'stalled', T0 - 40_000);
    expect(uiOf(store, 'click')).toEqual({ state: 'stalled', ageS: 2, since: T0 - 40_000 });
    expect(selectBanner(store.getState())).toEqual({ kind: 'stalled', since: T0 - 40_000 });
  });

  it('lagging: values shown with their age', () => {
    const store = liveStore();
    status(store, 'lagging');
    expect(uiOf(store, 'click')).toMatchObject({ state: 'lagging', ageS: 2 });
    expect(selectBanner(store.getState())).toEqual({ kind: 'lagging' });
  });

  it('no_new_data: live pipeline, the subscription got idle; new data ends it', () => {
    const store = liveStore();
    store.dispatch(idleReceived({ type: 'idle', sub: 'agg', since: T0 - 2_000, ts: T0 }));
    tick(store, T0 + 60_000);
    expect(uiOf(store, 'click')).toEqual({ state: 'no_new_data', ageS: 62, since: T0 - 2_000 });
    expect(selectBanner(store.getState())).toBeNull(); // a quiet tenant is not a failure
    data(store, T0 + 59_000);
    expect(uiOf(store, 'click').state).toBe('live');
  });

  it('[G40.derive-stale] stale: live pipeline, data older than 10 s, not idle; recovers with new data', () => {
    const store = liveStore();
    tick(store, T0 + 8_000);
    expect(uiOf(store, 'click')).toMatchObject({ state: 'live', ageS: 10 });
    tick(store, T0 + 8_500);
    expect(uiOf(store, 'click')).toMatchObject({ state: 'stale', ageS: 10.5 });
    data(store, T0 + 8_000);
    expect(uiOf(store, 'click')).toMatchObject({ state: 'live', ageS: 0.5 });
  });

  it('the clock offset is applied: a gateway clock 5 s ahead gives the true age, not 7 s or a negative one', () => {
    const store = liveStore(); // data at gateway T0 - 2 s
    // the middleware sends gateway-now (local now + offset); local time is 5 s behind the gateway's
    store.dispatch(clockTicked({ gatewayNow: T0, offsetMs: 5_000, sinceLastFrameMs: 500 }));
    expect(uiOf(store, 'click')).toMatchObject({ state: 'live', ageS: 2 });
    // a gateway clock behind ours: never a negative age
    data(store, T0 + 3_000);
    expect(uiOf(store, 'click').ageS).toBe(0);
  });

  it('[G40.derive-order] first match wins: offline over stalled over stale', () => {
    const store = liveStore();
    status(store, 'stalled');
    tick(store, T0 + 60_000, 2 * HB + 1);
    expect(uiOf(store, 'click').state).toBe('offline');
    expect(selectBanner(store.getState())?.kind).toBe('offline');
  });

  it('the result keeps its identity while nothing visible changed (ticks between 0.1 s steps)', () => {
    const store = liveStore();
    const select = makeSelectUiState();
    const a = select(store.getState(), { sub: 'agg', type: 'click' });
    tick(store, T0 + 20); // age 2.02 s rounds to 2.0
    expect(select(store.getState(), { sub: 'agg', type: 'click' })).toBe(a);
    tick(store, T0 + 500);
    expect(select(store.getState(), { sub: 'agg', type: 'click' })).not.toBe(a);
  });

  it('banner: no access wins, and nothing shows before the first connect', () => {
    const store = setupStore();
    expect(selectBanner(store.getState())).toBeNull();
    store.dispatch(connectionChanged({ ...open, phase: 'connecting' }));
    expect(selectBanner(store.getState())).toBeNull(); // the first connect is not a reconnect
    store.dispatch(connectionChanged({ ...open, phase: 'stopped', stopReason: 'forbidden' }));
    expect(selectBanner(store.getState())).toEqual({ kind: 'no_access', reason: 'forbidden' });
  });
});

describe('liveExtent: the "no flat line" rule', () => {
  const t = [T0 - 5 * M, T0 - 4 * M, T0 - 3 * M];
  const v = [1, 5, 3];

  it('[G40.no-flat-line] the line ends at the newest real point and the time since is a labelled gap', () => {
    const e = liveExtent(t, v, T0 - 3 * M + 30_000, T0, 10 * M, 'stalled');
    expect(e.points).toEqual([
      [T0 - 5 * M, 1],
      [T0 - 4 * M, 5],
      [T0 - 3 * M, 3],
    ]);
    expect(e.lastT).toBe(T0 - 3 * M);
    expect(e.gap).toEqual({ from: T0 - 3 * M + 30_000, to: T0, label: 'Pipeline stalled' });
    // no point at or near "now": the path's last x is the last point's, not the right edge
    const d = extentPath(e, 1000, 100, 10);
    const lastX = Number(d.split(' ').at(-2)!.replace(/^[ML]/, ''));
    expect(lastX).toBeCloseTo(700, 0);
  });

  it('no gap when live or when the data is current; short gaps are not shaded', () => {
    expect(liveExtent(t, v, T0 - 3 * M, T0, 10 * M, 'live').gap).toBeNull();
    expect(liveExtent(t, v, T0 - GAP_MIN_MS + 1, T0, 10 * M, 'stale').gap).toBeNull();
    expect(liveExtent(t, v, T0 - 3 * M, T0, 10 * M, 'offline').gap?.label).toBe('Not connected');
    expect(liveExtent(t, v, T0 - 3 * M, T0, 10 * M, 'no_new_data').gap?.label).toBe('No new events');
  });

  it('keeps one point left of the window so the line enters from the edge; nulls break it', () => {
    const e = liveExtent([T0 - 12 * M, T0 - 11 * M, T0 - 9 * M], [2, null, 4], T0 - 9 * M, T0, 10 * M, 'live');
    expect(e.points.map(([x]) => x)).toEqual([T0 - 11 * M, T0 - 9 * M]);
    expect(extentPath(e, 1000, 100, 10).startsWith('M')).toBe(true);
    expect(extentPath(e, 1000, 100, 10).includes('L')).toBe(false); // null then one point: no segment drawn across
  });
});

describe('status components', () => {
  it('DataAge says the age, in amber when stale, and "no new events since" when idle', () => {
    const store = liveStore();
    renderWithProviders(<DataAge target={{ sub: 'agg', type: 'click' }} />, { store });
    expect(screen.getByText(/2\.0 s old/)).toHaveAttribute('data-state', 'live');
    act(() => {
      tick(store, T0 + 20_000);
    });
    expect(screen.getByText(/22 s old/)).toHaveAttribute('data-state', 'stale');
    act(() => {
      store.dispatch(idleReceived({ type: 'idle', sub: 'agg', since: T0 - 2_000, ts: T0 }));
    });
    expect(screen.getByText(/No new events since/)).toHaveAttribute('data-state', 'no_new_data');
  });

  it('StaleOverlay greys the chart when stalled; LiveLine shades the gap and stops the trace', () => {
    const store = liveStore();
    status(store, 'stalled');
    tick(store, T0 + 3 * M);
    const { container } = renderWithProviders(
      <StaleOverlay target={{ sub: 'agg', type: 'click' }}>
        <LiveLine sub="agg" type="click" spanMs={10 * M} />
      </StaleOverlay>,
      { store },
    );
    expect(container.querySelector('[data-dimmed]')).not.toBeNull();
    expect(screen.getByText(/Pipeline stalled, 3 min old/)).toBeInTheDocument();
    expect(screen.getByTestId('gap')).toBeInTheDocument();
    expect(screen.getByTestId('trace').getAttribute('d')).toMatch(/^M[\d.]+ [\d.]+ L[\d.]+ [\d.]+$/);
  });

  it('ConnectionBadge and ReconnectBanner follow the connection', () => {
    const store = liveStore();
    renderWithProviders(
      <>
        <ConnectionBadge />
        <ReconnectBanner />
      </>,
      { store },
    );
    expect(screen.getByText('Live')).toBeInTheDocument();
    expect(screen.queryByTestId('status-banner')).toBeNull();
    act(() => {
      store.dispatch(connectionChanged({ ...open, phase: 'backoff', attempt: 1, retryInMs: 2_400 }));
    });
    expect(screen.getByText('Reconnecting')).toBeInTheDocument();
    expect(screen.getByText('Connection lost. Reconnecting in 3 s.')).toBeInTheDocument();
    act(() => {
      store.dispatch(connectionChanged(open));
      status(store, 'stalled', T0 - 40_000);
    });
    expect(screen.getByTestId('status-banner')).toHaveAttribute('data-kind', 'stalled');
    expect(screen.getByText(/^Pipeline stalled since /)).toBeInTheDocument();
  });
});
