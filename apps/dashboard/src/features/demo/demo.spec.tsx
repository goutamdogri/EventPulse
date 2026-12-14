import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { WireUsage } from '@eventpulse/realtime-protocol';
import { App } from '../../app/App';
import { setupStore, type AppStore } from '../../app/store';
import { scriptedSecond, setScriptStart } from '../../mocks/demoScript';
import { MOCK_API_KEY } from '../../mocks/handlers';
import { server } from '../../mocks/node';
import { MockGateway } from '../../realtime/mock';
import { credentials } from '../../services/credentials';
import { createTenantKeys, tenantKeys } from '../../services/tenantKeys';
import { renderWithProviders } from '../../test/utils';
import { markerLayout } from '../overview/chartModel';
import {
  realtimeStarted,
  realtimeStopped,
  subscribed,
  tenantUnwatched,
  tenantWatched,
} from '../realtime/realtimeActions';
import { selectHasKey } from '../auth/authSlice';
import { USAGE_SPEC } from './specs';
import { nullRuns, UsageChart } from './UsageChart';

// Step 6: the usage chart (null is a gap, markers at the right x), two tenants on two connections with no mixing,
// the watched keys kept out of Redux, and video mode without the shell's controls.

const T = Date.parse('2026-12-14T10:00:00Z');
const sec = (ts: number, v: number | null, rl: number | null = 0): WireUsage => ({
  key: String(ts),
  ts,
  accepted: v,
  rate_limited: rl,
  payload_rejected: v === null ? null : 0,
});

describe('UsageChart', () => {
  // width 644: plot from x 44 to 636 (592 px) for 120 s ending at the end of the current second
  const props = { windowS: 120, now: T + 400, width: 644, height: 200, name: 'demo-noisy' };
  const xOf = (ts: number) => 44 + ((ts - (T + 1000 - 120_000)) / 120_000) * 592;

  it('draws a null second as a labelled gap, never as a bar of 0', () => {
    const rows = [sec(T - 4000, 40), sec(T - 3000, null, null), sec(T - 2000, null, null), sec(T - 1000, 50, 900)];
    const { container } = render(<UsageChart {...props} rows={rows} />);
    const gaps = screen.getAllByTestId('usage-gap');
    expect(gaps).toHaveLength(1); // two null seconds in a row: one gap
    expect(gaps[0]).toHaveTextContent('usage unavailable');
    const rect = gaps[0]!.querySelector('rect')!;
    expect(Number(rect.getAttribute('x'))).toBeCloseTo(xOf(T - 3000), 3);
    expect(Number(rect.getAttribute('width'))).toBeCloseTo((2000 / 120_000) * 592, 3);
    // no bar for the null seconds; the others are stacked
    expect(container.querySelector(`g[data-ts="${T - 3000}"]`)).toBeNull();
    expect(container.querySelectorAll(`g[data-ts="${T - 1000}"] rect`)).toHaveLength(2);
    expect(screen.getByRole('img')).toHaveAccessibleName(/Usage unavailable for 2 s/);
    expect(nullRuns(rows)).toEqual([[T - 3000, T - 2000]]);
  });

  it('draws each marker at its time, labelled where it fits', () => {
    const markers = [
      { at: T - 60_000, label: 'noisy: noisy' },
      { at: T - 200_000, label: 'before the window' },
    ];
    render(<UsageChart {...props} rows={[sec(T - 1000, 40)]} markers={markers} />);
    const lines = screen.getAllByTestId('usage-marker');
    expect(lines).toHaveLength(1); // the one outside the 120 s is not drawn
    expect(Number(lines[0]!.getAttribute('data-x'))).toBeCloseTo(xOf(T - 60_000), 1);
    expect(lines[0]).toHaveTextContent('noisy: noisy');
  });

  it('marker labels go right, else left, else nowhere', () => {
    const w = () => 40;
    const at = (...xs: number[]) => xs.map((x) => ({ at: x, label: 'x' }));
    const sides = (xs: number[]) => markerLayout(at(...xs), (t) => t, 300, w).map((p) => (p.label ? p.side : '-'));
    expect(sides([10, 100])).toEqual(['right', 'right']);
    expect(sides([10, 280])).toEqual(['right', 'left']); // no room before the plot's end: left of the line
    expect(sides([10, 30, 280])).toEqual(['-', 'right', 'left']);
  });
});

describe('tenant keys', () => {
  it('keeps watched keys in the given storage only, and forgets them all on clear', () => {
    const map = new Map<string, string>();
    const storage = {
      getItem: (k: string) => map.get(k) ?? null,
      setItem: (k: string, v: string) => void map.set(k, v),
      removeItem: (k: string) => void map.delete(k),
    };
    const keys = createTenantKeys(storage);
    keys.set(' demo-noisy ', ' k1 ');
    keys.set('demo-globex', 'k2');
    expect(keys.get('demo-noisy')).toBe('k1');
    expect(createTenantKeys(storage).labels()).toEqual(['demo-noisy', 'demo-globex']); // a reload reads them back
    keys.remove('demo-globex');
    expect(createTenantKeys(storage).labels()).toEqual(['demo-noisy']);
    keys.clear();
    expect(map.size).toBe(0);
    expect(() => keys.set('x', ' ')).toThrow();
  });
});

describe('two tenants', () => {
  let gw: MockGateway;
  let store: AppStore;
  const tickets: string[] = [];

  beforeEach(() => {
    setScriptStart(Date.now() - 75_000); // demo-noisy has been in its noisy phase for 15 s
    gw = new MockGateway({ heartbeatMs: 5_000 });
    store = setupStore(
      { auth: { hasKey: true, label: 'demo-acme', rejected: null } },
      {
        realtime: {
          transport: async () => gw.transport,
          raf: (cb) => setTimeout(cb, 16) as unknown as number,
          caf: (id) => clearTimeout(id),
        },
      },
    );
    tickets.length = 0;
    server.events.on('request:start', ({ request }) => {
      if (new URL(request.url).pathname === '/v1/realtime/ticket') tickets.push(request.headers.get('authorization')!);
    });
    credentials.set(MOCK_API_KEY);
    tenantKeys.set('noisy', 'mock-noisy');
  });
  afterEach(() => {
    store.dispatch(realtimeStopped());
    gw.dispose();
    server.events.removeAllListeners();
  });

  it('opens one connection per tenant, each with its own ticket, and never mixes their usage', async () => {
    store.dispatch(realtimeStarted());
    store.dispatch(subscribed(USAGE_SPEC));
    store.dispatch(tenantWatched({ label: 'noisy' }));

    await vi.waitFor(() => expect(gw.connections).toBe(2));
    expect(new Set(tickets)).toEqual(new Set([`Bearer ${MOCK_API_KEY}`, 'Bearer mock-noisy']));
    await vi.waitFor(() => {
      const u = store.getState().usage;
      expect(u.byTenant['']?.rows.length).toBeGreaterThan(0);
      expect(u.byTenant['noisy']?.rows.length).toBeGreaterThan(0);
      expect(u.watched).toEqual([{ label: 'noisy', phase: 'open' }]);
    });

    const { byTenant } = store.getState().usage;
    // the watched tenant's rows are exactly its own (demo-noisy's script) ...
    for (const r of byTenant['noisy']!.rows) expect(r).toEqual(scriptedSecond('demo-noisy', r.ts));
    expect(Math.max(...byTenant['noisy']!.rows.map((r) => r.rate_limited ?? 0))).toBeGreaterThan(800);
    // ... and the signed-in tenant's are not: its own traffic, no flood of 429s
    expect(Math.max(...byTenant['']!.rows.map((r) => r.accepted ?? 0))).toBeGreaterThan(100);
    expect(Math.max(...byTenant['']!.rows.map((r) => r.rate_limited ?? 0))).toBeLessThan(200);

    // the key never reaches the store; unwatching closes that connection and drops its data
    expect(JSON.stringify(store.getState())).not.toContain('mock-noisy');
    store.dispatch(tenantUnwatched({ label: 'noisy' }));
    await vi.waitFor(() => expect(gw.connections).toBe(1));
    expect(store.getState().usage.byTenant['noisy']).toBeUndefined();
  });

  it('a watched tenant’s wrong key stops only that connection, and signs nobody out', async () => {
    tenantKeys.set('wrong', 'not-a-key');
    store.dispatch(realtimeStarted());
    store.dispatch(tenantWatched({ label: 'wrong' }));
    await vi.waitFor(() =>
      expect(store.getState().usage.watched).toEqual([{ label: 'wrong', phase: 'stopped', stopReason: 'bad_key' }]),
    );
    expect(selectHasKey(store.getState())).toBe(true); // still signed in
    expect(store.getState().auth.rejected).toBeNull();
    await vi.waitFor(() => expect(store.getState().connection.phase).toBe('open'));
  });
});

describe('Demo and video views', () => {
  const signedIn = { auth: { hasKey: true, label: 'demo-acme', rejected: null } };
  beforeEach(() => credentials.set(MOCK_API_KEY));

  it('adds a watched tenant: the key goes to tenantKeys, the label to the store', async () => {
    const user = userEvent.setup();
    window.location.hash = '#/demo';
    const { store } = renderWithProviders(<App />, { preloadedState: signedIn });
    expect(await screen.findByRole('heading', { name: 'demo-acme' })).toBeInTheDocument();
    await user.type(screen.getByLabelText('Name'), 'demo-noisy');
    await user.type(screen.getByLabelText('API key'), 'mock-noisy');
    await user.click(screen.getByRole('button', { name: 'Watch tenant' }));

    const panel = await screen.findByRole('region', { name: 'demo-noisy' });
    expect(within(panel).getByRole('button', { name: 'Stop watching demo-noisy' })).toBeInTheDocument();
    expect(tenantKeys.get('demo-noisy')).toBe('mock-noisy');
    expect(store.getState().usage.watched.map((w) => w.label)).toEqual(['demo-noisy']);
    expect(JSON.stringify(store.getState())).not.toContain('mock-noisy');
    expect(screen.getByLabelText('API key')).toHaveValue(''); // never shown again

    await user.click(within(panel).getByRole('button', { name: 'Stop watching demo-noisy' }));
    expect(screen.queryByRole('region', { name: 'demo-noisy' })).toBeNull();
    expect(tenantKeys.get('demo-noisy')).toBeNull();
  });

  it('video mode shows throughput, alerts and usage, without tabs, sign-out or debug controls', async () => {
    window.location.hash = '#/video';
    renderWithProviders(<App />, { preloadedState: signedIn });
    expect(await screen.findByTestId('video-mode')).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Events per minute' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Alerts' })).toBeInTheDocument();
    expect(screen.getByRole('region', { name: 'demo-acme' })).toBeInTheDocument();
    expect(screen.queryByRole('navigation', { name: 'Views' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Sign out' })).toBeNull();
    expect(screen.queryAllByRole('button')).toHaveLength(0); // no mock faults, no debug controls
    expect(document.documentElement.style.fontSize).toBe('18px');
  });

  it('signing out forgets the watched tenants’ keys too', async () => {
    const user = userEvent.setup();
    tenantKeys.set('demo-noisy', 'mock-noisy');
    window.location.hash = '#/demo';
    const { store } = renderWithProviders(<App />, { preloadedState: signedIn });
    expect(await screen.findByRole('region', { name: 'demo-noisy' })).toBeInTheDocument(); // restored on start
    await user.click(screen.getByRole('button', { name: 'Sign out' }));
    expect(tenantKeys.labels()).toEqual([]);
    expect(store.getState().usage.watched).toEqual([]);
  });
});
