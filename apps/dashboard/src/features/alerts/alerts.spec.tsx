import { act, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http } from 'msw';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { WireAlert } from '@eventpulse/realtime-protocol';
import { setupStore, type AppStore } from '../../app/store';
import { HISTORY_REFRESH_MS } from '../../app/listener';
import { server } from '../../mocks/node';
import { API, MOCK_API_KEY } from '../../mocks/handlers';
import { credentials } from '../../services/credentials';
import { renderWithProviders } from '../../test/utils';
import { framesFlushed, type SubBatch } from '../realtime/realtimeActions';
import { AlertBanner } from './AlertBanner';
import { alertsApi } from './alertsApi';
import { selectFiringAlerts, selectLiveAlerts } from './alertsSlice';
import { AlertsView } from './AlertsView';

// Step 5: the live alerts (order, banner), the paged history (at most 200 rows), and the one debounced history
// refetch a burst of resolves causes.

const T = Date.parse('2026-12-14T10:00:00Z');
const alert = (rule: string, state: WireAlert['state'], at = T, extra: Partial<WireAlert> = {}): WireAlert => ({
  key: `${rule}|a1`,
  rule_id: rule,
  rule_name: `Rule ${rule}`,
  alert_id: `${rule}-a1`,
  seq: state === 'PENDING' ? 1 : state === 'FIRING' ? 2 : 3,
  transition: state === 'OK' ? 'PENDING_CANCELLED' : state,
  state,
  window_start: at - 60_000,
  window_end: at,
  value: 3,
  threshold: 2,
  reason: null,
  severity: 'critical',
  occurred_at: at,
  ...extra,
});
const batch = (b: Partial<Extract<SubBatch, { channel: 'alerts' }>>): SubBatch => ({
  sub: 'alerts',
  channel: 'alerts',
  upserts: [],
  removes: [],
  ...b,
});
const flush = (store: AppStore, ...batches: SubBatch[]) => store.dispatch(framesFlushed({ receivedAt: 0, batches }));
const snapshot = (store: AppStore, data: WireAlert[]) =>
  flush(store, batch({ snapshot: { data, recent_ms: 3_600_000 } }));

beforeEach(() => credentials.set(MOCK_API_KEY));
afterEach(() => vi.useRealTimers());

describe('live alerts', () => {
  it('ranks firing, then pending, then resolved; a resolved alert moves down', () => {
    const store = setupStore();
    snapshot(store, [alert('r1', 'RESOLVED'), alert('r2', 'PENDING'), alert('r3', 'FIRING')]);
    expect(selectLiveAlerts(store.getState()).map((a) => a.rule_id)).toEqual(['r3', 'r2', 'r1']);

    flush(store, batch({ upserts: [alert('r3', 'RESOLVED', T + 60_000)] }));
    expect(selectLiveAlerts(store.getState()).map((a) => `${a.rule_id}:${a.state}`)).toEqual([
      'r2:PENDING',
      'r3:RESOLVED',
      'r1:RESOLVED',
    ]);
  });

  it('drops a cancelled pending alert', () => {
    const store = setupStore();
    snapshot(store, [alert('r2', 'PENDING')]);
    flush(store, batch({ upserts: [alert('r2', 'OK')] }));
    expect(selectLiveAlerts(store.getState())).toEqual([]);
  });

  it('keeps the firing list the same array until one starts or stops firing', () => {
    const store = setupStore();
    snapshot(store, [alert('r1', 'FIRING'), alert('r2', 'PENDING')]);
    const before = selectFiringAlerts(store.getState());
    flush(store, batch({ upserts: [alert('r2', 'PENDING', T, { value: 9 })] }));
    expect(selectFiringAlerts(store.getState())).toBe(before);
  });

  it('shows the bell while an alert fires; it opens the list, with a link to the Alerts view', async () => {
    const store = setupStore();
    const { rerender } = renderWithProviders(<AlertBanner onAlertsView={false} />, { store });
    expect(screen.queryByTestId('alert-banner')).toBeNull();

    act(() => void snapshot(store, [alert('r1', 'FIRING'), alert('r2', 'FIRING')]));
    const banner = screen.getByTestId('alert-banner');
    expect(banner).toHaveTextContent('Rule r1 is firing since');
    expect(banner).toHaveTextContent('1 more alert is firing.');
    const bell = within(banner).getByRole('button', { name: '2 alerts firing' });
    await userEvent.click(bell);
    expect(bell).toHaveAttribute('aria-expanded', 'true');
    expect(within(banner).getByText('Rule r2')).toBeInTheDocument();
    expect(within(banner).getByRole('link', { name: 'Open alerts' })).toHaveAttribute('href', '#/alerts');

    rerender(<AlertBanner onAlertsView />);
    expect(screen.queryByRole('link', { name: 'Open alerts' })).toBeNull();

    act(() => void flush(store, batch({ upserts: [alert('r1', 'RESOLVED'), alert('r2', 'RESOLVED')] })));
    expect(screen.queryByTestId('alert-banner')).toBeNull();
  });
});

describe('alert history', () => {
  it('loads older pages and never holds more than 200 rows', async () => {
    const user = userEvent.setup();
    const seen: URL[] = [];
    server.events.on('request:start', ({ request }) => {
      const u = new URL(request.url);
      // the table's pages (the timeline reads the same endpoint at 500 a page)
      if (u.pathname === '/v1/alerts/history' && u.searchParams.get('limit') !== '500') seen.push(u);
    });
    const { store } = renderWithProviders(<AlertsView />);
    const table = await screen.findByRole('table', { name: 'Alert history' });
    const rows = () => within(table).getAllByRole('row').length - 1;
    expect(rows()).toBe(100);
    const first = seen[0]!;
    expect(first.searchParams.get('limit')).toBe('100');
    expect(Date.parse(first.searchParams.get('to')!) - Date.parse(first.searchParams.get('from')!)).toBe(
      7 * 86_400_000,
    );
    expect(first.searchParams.has('cursor')).toBe(false);

    await user.click(screen.getByRole('button', { name: 'Show older' }));
    await vi.waitFor(() => expect(rows()).toBe(200));
    await user.click(screen.getByRole('button', { name: 'Show older' }));
    await vi.waitFor(() => expect(seen).toHaveLength(3));
    await screen.findByRole('button', { name: 'Back to newest' });
    expect(rows()).toBeLessThanOrEqual(200);
    // the cache itself keeps two pages, not three
    const entry = Object.values(store.getState().api.queries).find((q) => q?.endpointName === 'getAlertHistory');
    expect((entry!.data as { pages: unknown[] }).pages).toHaveLength(2);
    // the cursor goes back with the query it belongs to
    expect(seen[2]!.searchParams.get('cursor')).toBeTruthy();
    expect(seen[2]!.searchParams.get('from')).toBe(first.searchParams.get('from'));
    server.events.removeAllListeners();
  });

  it('filters by rule', async () => {
    const user = userEvent.setup();
    renderWithProviders(<AlertsView />);
    await screen.findByRole('table', { name: 'Alert history' });
    await user.selectOptions(await screen.findByRole('combobox', { name: 'Rule' }), 'r_signup');
    await vi.waitFor(() => {
      const names = within(screen.getByRole('table', { name: 'Alert history' }))
        .getAllByRole('rowheader')
        .map((c) => c.textContent);
      expect(new Set(names)).toEqual(new Set(['Sign-ups stopped']));
    });
  });

  it('links each live alert to Explore at its window, with the rule’s type and metric', async () => {
    const store = setupStore();
    snapshot(store, [alert('r_checkout', 'FIRING')]);
    renderWithProviders(<AlertsView />, { store });
    // scoped to the alert's row: a query over the whole page (100 history links) is slow in jsdom
    const row = (await screen.findByRole('heading', { name: 'Rule r_checkout' })).closest('article')!;
    const live = within(row).getByRole('link', { name: 'Explore Rule r_checkout' });
    await vi.waitFor(() => expect(live.getAttribute('href')).toContain('types=checkout.started'));
    expect(live.getAttribute('href')).toContain('metric=avg');
    expect(live.getAttribute('href')).toContain(encodeURIComponent(new Date(T - 60_000 - 1_800_000).toISOString()));
  });

  it('refetches the history once, 5 s after a burst of resolves, and not for a snapshot', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let calls = 0;
    server.events.on('request:start', ({ request }) => {
      if (new URL(request.url).pathname === '/v1/alerts/history') calls++;
    });
    const store = setupStore();
    const sub = store.dispatch(
      alertsApi.endpoints.getAlertHistory.initiate({ from: '2026-12-07T10:00:00Z', to: '2026-12-14T10:00:00Z' }),
    );
    await vi.waitFor(() => expect(calls).toBe(1));

    // a snapshot that holds resolved alerts is not news
    snapshot(store, [alert('r1', 'RESOLVED')]);
    // a burst: three resolves within a second
    for (const r of ['r1', 'r2', 'r3']) {
      flush(store, batch({ upserts: [alert(r, 'RESOLVED')] }));
      await vi.advanceTimersByTimeAsync(300);
    }
    await vi.advanceTimersByTimeAsync(HISTORY_REFRESH_MS - 1_000);
    expect(calls).toBe(1);
    await vi.advanceTimersByTimeAsync(1_000);
    await vi.waitFor(() => expect(calls).toBe(2));
    await vi.advanceTimersByTimeAsync(HISTORY_REFRESH_MS * 2);
    expect(calls).toBe(2);
    sub.unsubscribe();
    server.events.removeAllListeners();
  });

  it('shows an error with a way to try again', async () => {
    const user = userEvent.setup();
    let fail = true;
    server.use(
      http.get(API.alertHistory, () =>
        fail ? Response.json({ statusCode: 503, error: 'unavailable', message: 'down' }, { status: 503 }) : undefined,
      ),
    );
    renderWithProviders(<AlertsView />);
    const msg = await screen.findByRole('alert');
    expect(msg).toHaveTextContent('The history could not be loaded (503)');
    fail = false;
    await user.click(within(msg).getByRole('button', { name: 'Try again' }));
    expect(await screen.findByRole('table', { name: 'Alert history' })).toBeInTheDocument();
  });
});

describe('alert presentation', () => {
  it('groups transitions into episodes: pending, firing, resolved; a cancelled one never fires', async () => {
    const { episodesOf } = await import('./AlertTimeline');
    const tr = (alert_id: string, seq: number, transition: string, at: string) =>
      ({ rule_id: 'r', alert_id, seq, transition, window_start: at }) as never;
    const eps = episodesOf([
      tr('a2', 1, 'PENDING', '2026-12-14T11:00:00Z'),
      tr('a1', 3, 'RESOLVED', '2026-12-14T10:20:00Z'),
      tr('a1', 1, 'PENDING', '2026-12-14T10:00:00Z'),
      tr('a1', 2, 'FIRING', '2026-12-14T10:02:00Z'),
      tr('a2', 2, 'PENDING_CANCELLED', '2026-12-14T11:01:00Z'),
    ]);
    expect(eps.map((e) => e.alertId)).toEqual(['a1', 'a2']);
    expect(eps[0]).toMatchObject({
      pendingAt: Date.parse('2026-12-14T10:00:00Z'),
      firingAt: Date.parse('2026-12-14T10:02:00Z'),
      endAt: Date.parse('2026-12-14T10:20:00Z'),
    });
    expect(eps[1]!.firingAt).toBeNull();
  });

  it('says the rule in words, and how long', async () => {
    const { ruleSentence, formatSince } = await import('./AlertCard');
    const rule = {
      event_type: 'order.created',
      metric: 'count',
      window: '1m',
      op: '>',
      threshold: 1500,
      for_windows: 2,
    };
    expect(ruleSentence(rule as never)).toBe('order.created, events per minute, above 1,500 for 2 windows in a row');
    expect(formatSince(30_000)).toBe('under a minute');
    expect(formatSince(12 * 60_000)).toBe('12 min');
    expect(formatSince(125 * 60_000)).toBe('2 h 5 min');
  });
});

describe('alert timeline read', () => {
  it('follows every page of the range at 500 a page, and says when it is complete', async () => {
    const limits: string[] = [];
    server.events.on('request:start', ({ request }) => {
      const u = new URL(request.url);
      if (u.pathname === '/v1/alerts/history') limits.push(u.searchParams.get('limit') ?? '');
    });
    const store = setupStore();
    const arg = { from: '2026-11-14T10:00:00Z', to: '2026-12-14T10:00:00Z' }; // 30 days: more than one page
    const sub = store.dispatch(alertsApi.endpoints.getAlertTimeline.initiate(arg));
    const r = await sub;
    const all = await store.dispatch(
      alertsApi.endpoints.getAlertHistory.initiate(arg, { initialPageParam: null } as never),
    );
    expect(r.data?.complete).toBe(true);
    expect(limits.filter((l) => l === '500').length).toBeGreaterThan(1);
    // nothing skipped or repeated across pages
    const keys = new Set(r.data!.transitions.map((t) => `${t.alert_id}|${t.seq}`));
    expect(keys.size).toBe(r.data!.transitions.length);
    expect(all.data?.pages[0]?.transitions[0]).toEqual(r.data!.transitions[0]);
    sub.unsubscribe();
    server.events.removeAllListeners();
  });
});
