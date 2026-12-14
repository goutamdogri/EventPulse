import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { UnknownAction } from '@reduxjs/toolkit';
import { skipToken } from '@reduxjs/toolkit/query/react';
import { useAppDispatch, useAppSelector, useAppStore } from '../../app/hooks';
import { Button, Segmented, Select, cx } from '../../components/ui';
import type { ApiError } from '../../services/api';
import { ColorBook } from '../overview/colorBook';
import { formatCount, type ChartModel } from '../overview/chartModel';
import { useElementSize } from '../overview/hooks';
import { UplotChart } from '../overview/UplotChart';
import { useGetAggregatesQuery, useGetTopTypesQuery, useGetTypesQuery, type AggregateRow } from './exploreApi';
import {
  MAX_TYPES,
  exploreLoaded,
  metricChanged,
  rangeChanged,
  selectExplore,
  typeToggled,
  typesCleared,
  windowChanged,
  type ExploreState,
} from './exploreSlice';
import { exploreFromHash, exploreToHash } from './exploreUrl';
import {
  METRICS,
  METRIC_LABEL,
  PRESETS,
  PRESET_LABEL,
  WINDOW_LABEL,
  WINDOW_SPEC,
  autoWindow,
  resolveRange,
  type Metric,
  type Preset,
  type WindowChoice,
  type WindowName,
} from './range';

// Explore (S9-F7): any past range, by type and metric, from the query API's stored aggregates. The state lives in
// exploreSlice and in the URL hash; the data is RTK Query's (a new argument is a new request, the same argument a
// cache hit, a late answer for an old argument never shows).

const CHART_H = 320;
const iso = (ms: number) => new Date(ms).toISOString();

/** The URL is the source on load and on back / forward; user actions write it (replaceState, no history entry). */
function useExploreUrl() {
  const dispatch = useAppDispatch();
  const store = useAppStore();
  useLayoutEffect(() => {
    const load = () => {
      if (!window.location.hash.startsWith('#/explore')) return;
      const next = exploreFromHash(window.location.hash);
      if (exploreToHash(next) !== exploreToHash(selectExplore(store.getState()))) dispatch(exploreLoaded(next));
    };
    load();
    window.addEventListener('hashchange', load);
    return () => window.removeEventListener('hashchange', load);
  }, [dispatch, store]);
  return useCallback(
    (action: UnknownAction) => {
      dispatch(action);
      const hash = exploreToHash(selectExplore(store.getState()));
      if (window.location.hash !== hash) window.history.replaceState(null, '', hash);
    },
    [dispatch, store],
  );
}

type Act = ReturnType<typeof useExploreUrl>;

/**
 * Renders nothing until the store holds what the URL says (one layout effect, before paint), so a link never sends the
 * default view's requests first.
 */
export function ExploreView() {
  const act = useExploreUrl();
  const s = useAppSelector(selectExplore);
  const hash = window.location.hash;
  if (hash.startsWith('#/explore') && exploreToHash(exploreFromHash(hash)) !== exploreToHash(s)) return null;
  return <ExploreBody s={s} act={act} />;
}

/** Now, to the minute: changes on each minute boundary, so a preset moves on with the clock. */
function useMinute() {
  const [minute, setMinute] = useState(() => Math.floor(Date.now() / 60_000) * 60_000);
  useEffect(() => {
    const id = setTimeout(() => setMinute(Math.floor(Date.now() / 60_000) * 60_000), minute + 60_000 - Date.now());
    return () => clearTimeout(id);
  }, [minute]);
  return minute;
}

/** `datetime-local` value (the viewer's clock) <-> epoch ms */
const toLocalInput = (ms: number) => {
  const d = new Date(ms);
  const p = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`;
};
const fromLocalInput = (v: string) => (v ? new Date(v).getTime() : Number.NaN);

const dayFmt = new Intl.DateTimeFormat(undefined, { weekday: 'short', month: 'short', day: 'numeric' });
const timeFmt = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', hour12: false });
/** "Mon, Dec 14, 14:45 to 15:45" or, across days, "Sun, Dec 13, 09:00 to Mon, Dec 14, 09:00". */
export function rangeSummary(from: number, to: number): string {
  const a = new Date(from);
  const b = new Date(to);
  const sameDay = a.toDateString() === b.toDateString();
  return sameDay
    ? `${dayFmt.format(a)}, ${timeFmt.format(a)} to ${timeFmt.format(b)}`
    : `${dayFmt.format(a)}, ${timeFmt.format(a)} to ${dayFmt.format(b)}, ${timeFmt.format(b)}`;
}

function CustomRange({
  from,
  to,
  onChange,
  error,
}: {
  from: number;
  to: number;
  onChange: (r: { from: number; to: number }) => void;
  error: string | null;
}) {
  const [draft, setDraft] = useState({ from: toLocalInput(from), to: toLocalInput(to) });
  const [shown, setShown] = useState({ from, to });
  if (shown.from !== from || shown.to !== to) {
    // the range changed elsewhere (a preset, a link): show it (state adjusted while rendering, React's pattern)
    setShown({ from, to });
    setDraft({ from: toLocalInput(from), to: toLocalInput(to) });
  }
  const f = fromLocalInput(draft.from);
  const t = fromLocalInput(draft.to);
  const valid = Number.isFinite(f) && Number.isFinite(t) && f < t;
  // typed input becomes the query argument 300 ms after the last keystroke
  useEffect(() => {
    if (!valid || (f === from && t === to)) return;
    const id = setTimeout(() => onChange({ from: f, to: t }), 300);
    return () => clearTimeout(id);
  }, [f, t, valid, from, to, onChange]);
  const message = !valid ? 'The start must be before the end.' : error;
  const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
  return (
    <fieldset className="flex flex-col gap-1.5">
      <legend className="sr-only">Custom range</legend>
      {/* one control: the two ends joined by a dash, in the field style of the rest of the app */}
      <div
        className={cx(
          'flex w-fit max-w-full flex-wrap items-center gap-x-1 rounded-field border bg-sheet py-1 pr-1 pl-3 text-sm',
          'focus-within:border-pen focus-within:ring-3 focus-within:ring-pen-soft',
          message ? 'border-alarm' : 'border-grid-strong hover:border-graphite',
        )}
      >
        <svg aria-hidden="true" viewBox="0 0 16 16" className="mr-1 size-4 shrink-0 text-graphite">
          <rect x="2" y="3" width="12" height="11" rx="2" fill="none" stroke="currentColor" strokeWidth="1.3" />
          <path d="M2 6.5h12M5.5 1.5v3M10.5 1.5v3" stroke="currentColor" strokeWidth="1.3" strokeLinecap="round" />
        </svg>
        <label className="sr-only" htmlFor="explore-from">
          From
        </label>
        <input
          id="explore-from"
          type="datetime-local"
          value={draft.from}
          onChange={(e) => setDraft((d) => ({ ...d, from: e.target.value }))}
          aria-invalid={!!message}
          className="range-end rounded-[6px] px-1.5 py-1 text-ink focus:bg-pen-soft focus:outline-none"
        />
        <span className="inline-flex items-center gap-x-1">
          <span aria-hidden="true" className="px-0.5 text-graphite">
            –
          </span>
          <label className="sr-only" htmlFor="explore-to">
            To
          </label>
          <input
            id="explore-to"
            type="datetime-local"
            value={draft.to}
            onChange={(e) => setDraft((d) => ({ ...d, to: e.target.value }))}
            aria-invalid={!!message}
            className="range-end rounded-[6px] px-1.5 py-1 text-ink focus:bg-pen-soft focus:outline-none"
          />
        </span>
      </div>
      {message ? (
        <p role="alert" className="text-sm text-alarm">
          {message}
        </p>
      ) : (
        <p className="text-sm text-graphite">
          {rangeSummary(from, to)}, your time ({zone}).
        </p>
      )}
    </fieldset>
  );
}

const VALUE: Record<Metric, (r: AggregateRow) => number | null> = {
  count: (r) => r.cnt,
  value_count: (r) => r.value_cnt,
  sum: (r) => r.sum,
  avg: (r) => r.avg,
  min: (r) => r.min,
  max: (r) => r.max,
};

/** One figure per type over the whole range, for the table: a total for additive metrics, else min / mean / max. */
function summarize(metric: Metric, vals: number[]): number | null {
  if (!vals.length) return null;
  if (metric === 'min') return Math.min(...vals);
  if (metric === 'max') return Math.max(...vals);
  if (metric === 'avg') return vals.reduce((a, b) => a + b, 0) / vals.length;
  return vals.reduce((a, b) => a + b, 0);
}
const SUMMARY_LABEL: Record<Metric, string> = {
  count: 'Total',
  value_count: 'Total',
  sum: 'Total',
  avg: 'Mean',
  min: 'Smallest',
  max: 'Largest',
};
const num = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });

function errorText(e: ApiError): { text: string; retry: boolean } {
  if (e.status === 429) return { text: `Too many requests. Trying again in ${e.retryAfterS ?? 5} s.`, retry: false };
  if (e.status === 503) return { text: 'The query service is unavailable right now.', retry: true };
  if (e.status === 504) return { text: 'The query took too long. Try a shorter range or fewer types.', retry: true };
  if (e.status === 422)
    return { text: 'Too much data for one answer. Try a shorter range or fewer types.', retry: false };
  if (e.status === 'network') return { text: 'No connection to the query service.', retry: true };
  return { text: e.message, retry: true };
}

function ExploreBody({ s, act }: { s: ExploreState; act: Act }) {
  const minute = useMinute();
  const box = useRef<HTMLDivElement>(null);
  const { width } = useElementSize(box, { width: 800, height: CHART_H });
  const [book] = useState(() => new ColorBook());
  // the window the server suggested when ours had too many points, for this exact range and types
  const [fallback, setFallback] = useState<{ key: string; window: WindowName } | null>(null);

  const { from, to } = resolveRange(s.range, minute);
  const metric = s.metric;
  const span = to - from;

  // types: the chosen ones, or the busiest 8 of the range
  const top = useGetTopTypesQuery(s.types.length ? skipToken : { from: iso(from), to: iso(to), limit: MAX_TYPES });
  const types = useMemo(
    () => [...(s.types.length ? s.types : (top.data ?? []).map((t) => t.type))].sort(),
    [s.types, top.data],
  );
  const pickerWindow: WindowName = span <= WINDOW_SPEC['1m'].maxRangeMs ? '1m' : '1h';
  const picker = useGetTypesQuery({ window: pickerWindow, from: iso(from), to: iso(to) });

  const key = `${from}|${to}|${types.join(',')}|${s.window}`;
  const wanted: WindowName = s.window === 'auto' ? autoWindow(span, types.length, width) : s.window;
  const window = fallback?.key === key ? fallback.window : wanted;
  const ready = s.types.length > 0 || top.isSuccess;
  const agg = useGetAggregatesQuery(
    ready && types.length ? { window, from: iso(from), to: iso(to), types } : skipToken,
  );
  const error = agg.error as ApiError | undefined;

  // too many points: the server says which window fits; use it for this range and say so
  const suggested =
    error?.reason === 'too_many_points' && typeof error.body?.suggested_window === 'string'
      ? (error.body.suggested_window as WindowName)
      : null;
  // remembered for this key (set while rendering: the error goes away once the new window's request is made)
  if (suggested && fallback?.key !== key) setFallback({ key, window: suggested });

  // 429: honour Retry-After, then ask again
  const { refetch } = agg;
  useEffect(() => {
    if (error?.status !== 429) return;
    const id = setTimeout(() => void refetch(), (error.retryAfterS ?? 5) * 1000);
    return () => clearTimeout(id);
  }, [error, refetch]);

  const colors = useMemo(() => book.assign(types), [book, types]);
  const rows = agg.data?.rows;
  const model = useMemo((): ChartModel | null => {
    if (!rows || !agg.data) return null;
    const xs = [...new Set(rows.map((r) => Date.parse(r.window_start)))].sort((a, b) => a - b);
    const at = new Map(xs.map((x, i) => [x, i]));
    const byType = new Map<string, (number | null)[]>();
    for (const r of rows) {
      let ys = byType.get(r.type);
      if (!ys) byType.set(r.type, (ys = new Array<number | null>(xs.length).fill(null)));
      ys[at.get(Date.parse(r.window_start))!] = VALUE[metric](r);
    }
    const lines = [...byType.keys()]
      .sort((a, b) => types.indexOf(a) - types.indexOf(b))
      .map((t) => ({
        type: t,
        kind: 'type' as const,
        ys: byType.get(t)!,
        tail: null,
        open: null,
        dts: 0,
        label: t,
        color: colors.get(t) ?? '',
      }));
    return {
      x0: Date.parse(agg.data.from),
      x1: Math.min(Date.parse(agg.data.to), minute + 60_000), // the range's end, or now when it is in the future
      xs,
      lines,
      gap: null,
      offsetMs: 0,
    };
  }, [rows, agg.data, metric, types, colors, minute]);

  const summary = useMemo(
    () =>
      (model?.lines ?? []).map((l) => {
        const vals = l.ys.filter((v): v is number => v !== null);
        return {
          type: l.type,
          color: l.color,
          value: summarize(metric, vals),
          peak: vals.length ? Math.max(...vals) : null,
        };
      }),
    [model, metric],
  );

  const rangeError = error?.status === 400 && error.reason !== 'too_many_points' ? error.message : null;
  const tooMany = error?.reason === 'too_many_points' && !suggested;
  const other = error && error.status !== 400 ? errorText(error) : null;
  const preset = 'preset' in s.range ? s.range.preset : null;
  const onRange = useCallback((r: { from: number; to: number }) => act(rangeChanged(r)), [act]);

  return (
    <div className="mt-6 flex flex-col gap-6">
      {/* two groups with room between them: when (presets and the exact range) and what (metric, windows) */}
      <section
        aria-label="What to show"
        className="grid gap-x-10 gap-y-6 rounded-sheet border border-grid-strong/70 bg-sheet p-6 shadow-card lg:grid-cols-[minmax(0,1fr)_auto]"
      >
        <div className="flex min-w-0 flex-col items-start gap-3">
          <p className="text-sm font-medium">Time range</p>
          <Segmented<Preset>
            label="Range"
            options={PRESETS.map((p) => ({ value: p, label: PRESET_LABEL[p] }))}
            value={preset}
            onChange={(p) => act(rangeChanged({ preset: p }))}
          />
          <CustomRange from={from} to={to} error={rangeError} onChange={onRange} />
        </div>
        <div className="grid content-start gap-x-4 gap-y-4 sm:grid-cols-2 lg:border-l lg:border-grid lg:pl-10">
          <label className="flex flex-col gap-2 text-sm font-medium">
            Metric
            <Select
              className="w-full min-w-52 font-normal"
              value={s.metric}
              onChange={(e) => act(metricChanged(e.target.value as Metric))}
            >
              {METRICS.map((m) => (
                <option key={m} value={m}>
                  {METRIC_LABEL[m]}
                </option>
              ))}
            </Select>
          </label>
          <label className="flex flex-col gap-2 text-sm font-medium">
            Windows
            <Select
              className="w-full min-w-52 font-normal"
              value={s.window}
              onChange={(e) => act(windowChanged(e.target.value as WindowChoice))}
            >
              {(['auto', '1m', '5m_s1m', '1h'] as const).map((w) => (
                <option key={w} value={w}>
                  {WINDOW_LABEL[w]}
                  {w === 'auto' && s.window === 'auto' ? ` (${WINDOW_LABEL[wanted].toLowerCase()})` : ''}
                </option>
              ))}
            </Select>
          </label>
        </div>
      </section>

      <section
        aria-labelledby="explore-chart"
        className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
      >
        <div className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-1">
          <h2 id="explore-chart" className="font-display text-[17px] font-medium tracking-[-0.01em]">
            {METRIC_LABEL[s.metric]}, {WINDOW_LABEL[window].toLowerCase()}
          </h2>
          {agg.isFetching && <span className="text-sm text-graphite">Loading</span>}
        </div>
        {fallback?.key === key && (
          <p data-testid="downsampled" className="mt-1 text-sm text-graphite">
            Shown {WINDOW_LABEL[window].toLowerCase()}: per {wanted === '1m' ? 'minute' : 'window'} this range and these
            types would be more points than the chart can draw.
          </p>
        )}
        {s.types.length === 0 && (
          <p className="mt-1 text-sm text-graphite">The busiest {MAX_TYPES} types of the range.</p>
        )}

        {other && (
          <div role="alert" className="mt-3 flex flex-wrap items-center gap-3 text-sm">
            <span>{other.text}</span>
            {other.retry && <Button onClick={() => void refetch()}>Try again</Button>}
          </div>
        )}
        {tooMany && (
          <p role="alert" className="mt-3 text-sm">
            Too many points for this range and these types. Choose a shorter range or fewer types.
          </p>
        )}

        <div ref={box} className={cx('mt-4 min-w-0 transition-opacity', agg.isFetching && 'opacity-50')}>
          {model && model.lines.length > 0 ? (
            <UplotChart model={model} width={width} height={CHART_H} name="explore" />
          ) : (
            <p className="grid place-items-center text-sm text-graphite" style={{ height: CHART_H }}>
              {agg.isLoading || top.isLoading ? 'Loading' : 'No data in this range.'}
            </p>
          )}
        </div>

        {summary.length > 0 && (
          <table aria-label="Per type" className={cx('mt-4 w-full text-sm', agg.isFetching && 'opacity-50')}>
            <thead className="text-graphite">
              <tr>
                <th scope="col" className="py-2 pr-4 text-left font-normal">
                  Type
                </th>
                <th scope="col" className="py-2 pr-4 text-right font-normal">
                  {SUMMARY_LABEL[s.metric]} in range
                </th>
                <th scope="col" className="py-2 text-right font-normal">
                  Highest window
                </th>
              </tr>
            </thead>
            <tbody>
              {summary.map((r) => (
                <tr key={r.type} data-type={r.type} className="border-t border-grid">
                  <th scope="row" className="py-2 pr-4 text-left font-normal">
                    <span
                      aria-hidden="true"
                      className="mr-2.5 inline-block h-0.5 w-3 rounded-full align-middle"
                      style={{ background: r.color }}
                    />
                    {r.type}
                  </th>
                  <td className="py-2 pr-4 text-right tabular-nums">
                    {r.value === null
                      ? '–'
                      : s.metric === 'count' || s.metric === 'value_count'
                        ? formatCount(r.value)
                        : num.format(r.value)}
                  </td>
                  <td className="py-2 text-right tabular-nums">{r.peak === null ? '–' : num.format(r.peak)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <section
        aria-labelledby="types-title"
        className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
      >
        <div className="flex flex-wrap items-baseline justify-between gap-4">
          <h2 id="types-title" className="font-display text-[17px] font-medium tracking-[-0.01em]">
            Event types
          </h2>
          <span className="text-sm text-graphite">
            {s.types.length ? `${s.types.length} of at most ${MAX_TYPES} chosen` : 'None chosen: the busiest are shown'}
            {s.types.length > 0 && (
              <Button className="ml-2" onClick={() => act(typesCleared())}>
                Clear
              </Button>
            )}
          </span>
        </div>
        <ul aria-label="Event types" className="mt-3 grid gap-x-6 gap-y-1 sm:grid-cols-2 lg:grid-cols-3">
          {(picker.data ?? []).map((t) => {
            const on = s.types.includes(t.type);
            return (
              <li key={t.type}>
                <label
                  className={cx(
                    'flex cursor-pointer items-center gap-2.5 rounded-field px-2 py-1.5 text-sm hover:bg-paper',
                    !on && s.types.length >= MAX_TYPES && 'cursor-not-allowed opacity-50',
                  )}
                >
                  <input
                    type="checkbox"
                    checked={on}
                    disabled={!on && s.types.length >= MAX_TYPES}
                    onChange={() => act(typeToggled(t.type))}
                    className="size-4 accent-pen"
                  />
                  <span className="flex-1 truncate">{t.type}</span>
                  <span className="text-graphite tabular-nums">{formatCount(t.cnt)}</span>
                </label>
              </li>
            );
          })}
        </ul>
      </section>
    </div>
  );
}
