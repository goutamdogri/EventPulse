import { act, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { delay, http, HttpResponse } from 'msw';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { server } from '../../mocks/node';
import { API, MOCK_API_KEY } from '../../mocks/handlers';
import { credentials } from '../../services/credentials';
import { renderWithProviders } from '../../test/utils';
import { exploreInitialState, type ExploreState } from './exploreSlice';
import { exploreFromHash, exploreHref, exploreToHash } from './exploreUrl';
import { rangeSummary } from './ExploreView';
import { ExploreView } from './ExploreView';
import { autoWindow, PRESET_MS, resolveRange, type Preset } from './range';

// Step 5: Explore's range presets, window choice and the too_many_points fallback, stale answers, error states, the
// URL hash round trip and the cache.

const M = 60_000;
const NOW = Date.parse('2026-12-14T10:00:20Z'); // 20 s into a minute

/** every /v1/aggregates request the view makes */
function watchAggregates() {
  const seen: URL[] = [];
  server.events.on('request:start', ({ request }) => {
    const u = new URL(request.url);
    if (u.pathname === '/v1/aggregates') seen.push(u);
  });
  return seen;
}
const row = (type: string, ws: number, cnt: number) => ({
  type,
  window_start: new Date(ws).toISOString(),
  window_end: new Date(ws + M).toISOString(),
  cnt,
  value_cnt: 0,
  sum: null,
  min: null,
  max: null,
  avg: null,
  is_final: true,
});
const answer = (u: URL, cnt: number) =>
  HttpResponse.json({
    window: u.searchParams.get('window'),
    from: u.searchParams.get('from'),
    to: u.searchParams.get('to'),
    rows: [row('a', Date.parse(u.searchParams.get('from')!), cnt)],
    meta: { watermark_ms: null },
  });
/** the figure in the per-type table for type `a` */
const totalOfA = () =>
  within(screen.getByRole('table', { name: 'Per type' })).getByRole('rowheader', { name: 'a' }).nextElementSibling
    ?.textContent;
const open = (hash: string) => {
  window.location.hash = hash;
  return renderWithProviders(<ExploreView />);
};

beforeEach(() => {
  credentials.set(MOCK_API_KEY);
  vi.useFakeTimers({ now: NOW, shouldAdvanceTime: true });
});
afterEach(() => {
  vi.useRealTimers();
  server.events.removeAllListeners();
});

describe('range and window', () => {
  it('a preset ends at the next whole minute', () => {
    expect(resolveRange({ preset: '1h' }, NOW)).toEqual({ from: NOW - 20_000 + M - 3_600_000, to: NOW - 20_000 + M });
    // exactly on a minute: still the next one, so the open minute is in range
    expect(resolveRange({ preset: '15m' }, NOW - 20_000).to).toBe(NOW - 20_000 + M);
    expect(resolveRange({ from: 1, to: 2 }, NOW)).toEqual({ from: 1, to: 2 });
  });

  it('picks the finest window that fits the range, the chart and the point limit', () => {
    expect(autoWindow(3_600_000, 8, 800)).toBe('1m'); // 60 points
    expect(autoWindow(24 * 3_600_000, 8, 800)).toBe('1m'); // 1,440 points: fits 2 per pixel
    expect(autoWindow(24 * 3_600_000, 8, 600)).toBe('1h'); // a narrow chart: 1,440 > 1,200
    expect(autoWindow(24 * 3_600_000, 20, 1_000)).toBe('1h'); // 28,800 > 20,000 points
    expect(autoWindow(7 * 24 * 3_600_000, 1, 10_000)).toBe('1h'); // past 1m's 48 h
  });

  it.each(['15m', '1h', '6h', '24h', '7d'] as Preset[])('the %s preset asks for that range', async (p) => {
    const seen = watchAggregates();
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    open('#/explore?types=a');
    const label = { '15m': '15 min', '1h': '1 hour', '6h': '6 hours', '24h': '24 hours', '7d': '7 days' }[p];
    await user.click(await screen.findByRole('button', { name: label }));
    await vi.waitFor(() => expect(seen.length).toBeGreaterThan(0));
    const last = seen[seen.length - 1]!;
    const to = NOW - 20_000 + M;
    expect(last.searchParams.get('to')).toBe(new Date(to).toISOString());
    expect(last.searchParams.get('from')).toBe(new Date(to - PRESET_MS[p]).toISOString());
    expect(last.searchParams.get('window')).toBe(p === '7d' ? '1h' : '1m');
    expect(last.searchParams.get('type')).toBe('a');
    expect(last.searchParams.has('max_points')).toBe(false);
    expect(window.location.hash).toBe(`#/explore?range=${p}&types=a`);
  });

  it('on too_many_points, uses the window the server suggests and says so', async () => {
    const seen = watchAggregates();
    const from = new Date(NOW - 20_000 - 47 * 3_600_000).toISOString();
    const to = new Date(NOW - 20_000).toISOString();
    // 2,820 one-minute windows x 8 types = 22,560 points
    open(`#/explore?from=${from}&to=${to}&window=1m`);
    expect(await screen.findByTestId('downsampled')).toHaveTextContent('Shown per hour');
    expect(seen.map((u) => u.searchParams.get('window'))).toEqual(['1m', '1h']);
    expect(screen.getByRole('heading', { name: 'Events, per hour' })).toBeInTheDocument();
  });

  it('with no types chosen, shows the busiest 8 of the range', async () => {
    const seen = watchAggregates();
    open('#/explore');
    await screen.findByRole('table', { name: 'Per type' });
    expect(seen).toHaveLength(1);
    expect(seen[0]!.searchParams.get('type')!.split(',')).toHaveLength(8);
    expect(screen.getByText('The busiest 8 types of the range.')).toBeInTheDocument();
  });
});

describe('answers and errors', () => {
  it('a slow answer for an older range never replaces the newer one', async () => {
    server.use(
      http.get(API.aggregates, async ({ request }) => {
        const u = new URL(request.url);
        const span = Date.parse(u.searchParams.get('to')!) - Date.parse(u.searchParams.get('from')!);
        if (span === PRESET_MS['6h']) {
          await delay(400);
          return answer(u, 666);
        }
        return answer(u, span === PRESET_MS['15m'] ? 15 : 60);
      }),
    );
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    open('#/explore?range=1h&types=a');
    await vi.waitFor(() => expect(totalOfA()).toBe('60'));
    await user.click(screen.getByRole('button', { name: '6 hours' })); // slow
    await user.click(screen.getByRole('button', { name: '15 min' })); // fast
    await vi.waitFor(() => expect(totalOfA()).toBe('15'));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(600); // the 6 h answer arrives
    });
    expect(totalOfA()).toBe('15');
  });

  it('keeps the previous answer, dimmed, while the next one loads', async () => {
    server.use(
      http.get(API.aggregates, async ({ request }) => {
        const u = new URL(request.url);
        const span = Date.parse(u.searchParams.get('to')!) - Date.parse(u.searchParams.get('from')!);
        if (span === PRESET_MS['6h']) await delay(400);
        return answer(u, 60);
      }),
    );
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    open('#/explore?range=1h&types=a');
    await vi.waitFor(() => expect(totalOfA()).toBe('60'));
    await user.click(screen.getByRole('button', { name: '6 hours' }));
    expect(screen.getByRole('table', { name: 'Per type' })).toHaveClass('opacity-50');
    expect(screen.getByText('Loading')).toBeInTheDocument();
  });

  it('a second identical query makes no request', async () => {
    server.use(http.get(API.aggregates, ({ request }) => answer(new URL(request.url), 60)));
    const seen = watchAggregates();
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    open('#/explore?range=1h&types=a');
    await screen.findByRole('table', { name: 'Per type' });
    await user.click(screen.getByRole('button', { name: '15 min' }));
    await vi.waitFor(() => expect(seen).toHaveLength(2));
    await user.click(screen.getByRole('button', { name: '1 hour' }));
    await vi.waitFor(() => expect(totalOfA()).toBeTruthy());
    expect(seen).toHaveLength(2);
  });

  it('shows a range the API refuses at the range fields', async () => {
    const from = new Date(NOW - 3 * 86_400_000).toISOString();
    const to = new Date(NOW).toISOString();
    open(`#/explore?from=${from}&to=${to}&window=1m`); // 1m allows 48 h
    const msg = await screen.findByRole('alert');
    expect(msg.closest('fieldset')).not.toBeNull();
    expect(msg).toHaveTextContent(/range/i);
  });

  it('on 429, says so and asks again after Retry-After', async () => {
    let calls = 0;
    server.use(
      http.get(API.aggregates, ({ request }) => {
        calls++;
        if (calls === 1)
          return HttpResponse.json(
            { statusCode: 429, error: 'rate_limited', message: 'slow down' },
            { status: 429, headers: { 'Retry-After': '3' } },
          );
        return answer(new URL(request.url), 60);
      }),
    );
    open('#/explore?range=1h&types=a');
    expect(await screen.findByRole('alert')).toHaveTextContent('Too many requests. Trying again in 3 s.');
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(calls).toBe(1);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_500);
    });
    await vi.waitFor(() => expect(totalOfA()).toBe('60'));
    expect(calls).toBe(2);
  });

  it('on 503, says the service is unavailable and retries on request', async () => {
    let down = true;
    server.use(
      http.get(API.aggregates, ({ request }) =>
        down
          ? HttpResponse.json({ statusCode: 503, error: 'unavailable', message: 'x' }, { status: 503 })
          : answer(new URL(request.url), 60),
      ),
    );
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    open('#/explore?range=1h&types=a');
    const msg = await screen.findByRole('alert');
    expect(msg).toHaveTextContent('The query service is unavailable right now.');
    down = false;
    await user.click(within(msg).getByRole('button', { name: 'Try again' }));
    await vi.waitFor(() => expect(totalOfA()).toBe('60'));
  });

  it('on a network failure, says there is no connection', async () => {
    server.use(http.get(API.aggregates, () => HttpResponse.error()));
    open('#/explore?range=1h&types=a');
    expect(await screen.findByRole('alert')).toHaveTextContent('No connection to the query service.');
  });
});

describe('the URL hash', () => {
  const states: ExploreState[] = [
    exploreInitialState,
    { range: { preset: '7d' }, types: ['a.b', 'c'], metric: 'avg', window: '1h' },
    { range: { from: NOW - 3_600_000, to: NOW }, types: [], metric: 'max', window: '5m_s1m' },
  ];
  it.each(states)('round-trips %j', (s) => {
    expect(exploreFromHash(exploreToHash(s))).toEqual(s);
  });

  it('falls back to defaults for what it cannot read, and keeps at most 8 types', () => {
    const s = exploreFromHash('#/explore?range=2y&metric=p99&window=1d&from=x&types=a,a,b,c,d,e,f,g,h,i');
    expect(s).toEqual({ ...exploreInitialState, types: ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'] });
    expect(exploreFromHash('#/explore')).toEqual(exploreInitialState);
  });

  it('a link opens the view it names, with no request for the default view first', async () => {
    const seen = watchAggregates();
    open(exploreHref({ at: NOW - 30 * M, type: 'a', metric: 'avg' }));
    await screen.findByRole('heading', { name: 'Average value, per minute' });
    await vi.waitFor(() => expect(seen).toHaveLength(1));
    expect(seen[0]!.searchParams.get('type')).toBe('a');
    expect(seen[0]!.searchParams.get('from')).toBe(new Date(NOW - 60 * M).toISOString());
  });
});

describe('rangeSummary', () => {
  it('says the range in words: one day once, across days both', () => {
    const a = new Date(2026, 11, 14, 14, 45).getTime();
    expect(rangeSummary(a, a + 60 * 60_000)).toMatch(/Dec 14, 14:45 to 15:45$/);
    expect(rangeSummary(a - 24 * 3_600_000, a)).toMatch(/Dec 13, 14:45 to .*Dec 14, 14:45$/);
  });
});
