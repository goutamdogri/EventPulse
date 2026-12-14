import { exploreInitialState, MAX_TYPES, type ExploreState } from './exploreSlice';
import { METRICS, PRESETS, type Metric, type Preset, type WindowChoice } from './range';

// Explore's state in the URL hash: `#/explore?range=1h&types=a,b&metric=count&window=auto`, or `from` / `to` (RFC 3339,
// UTC) for a custom range. Unknown or broken values fall back to the defaults, never to an error page.

const WINDOWS: readonly WindowChoice[] = ['auto', '1m', '5m_s1m', '1h'];

export function exploreToHash(s: ExploreState): string {
  const q = new URLSearchParams();
  if ('preset' in s.range) q.set('range', s.range.preset);
  else {
    q.set('from', new Date(s.range.from).toISOString());
    q.set('to', new Date(s.range.to).toISOString());
  }
  if (s.types.length) q.set('types', s.types.join(','));
  if (s.metric !== 'count') q.set('metric', s.metric);
  if (s.window !== 'auto') q.set('window', s.window);
  return `#/explore?${q.toString()}`;
}

export function exploreFromHash(hash: string): ExploreState {
  const i = hash.indexOf('?');
  const q = new URLSearchParams(i >= 0 ? hash.slice(i + 1) : '');
  const d = exploreInitialState;
  const from = Date.parse(q.get('from') ?? '');
  const to = Date.parse(q.get('to') ?? '');
  const preset = q.get('range') as Preset | null;
  const range =
    Number.isFinite(from) && Number.isFinite(to) && from < to
      ? { from, to }
      : preset && PRESETS.includes(preset)
        ? { preset }
        : d.range;
  const types = [...new Set((q.get('types') ?? '').split(',').filter(Boolean))].slice(0, MAX_TYPES);
  const metric = q.get('metric') as Metric | null;
  const window = q.get('window') as WindowChoice | null;
  return {
    range,
    types,
    metric: metric && METRICS.includes(metric) ? metric : d.metric,
    window: window && WINDOWS.includes(window) ? window : d.window,
  };
}

/** A link into Explore around one moment (an alert's window), for one type and metric. */
export function exploreHref(o: { at: number; type?: string; metric?: string; spanMs?: number }): string {
  const span = o.spanMs ?? 60 * 60_000;
  const metric = METRICS.includes(o.metric as Metric) ? (o.metric as Metric) : 'count';
  return exploreToHash({
    range: { from: o.at - span / 2, to: o.at + span / 2 },
    types: o.type ? [o.type] : [],
    metric,
    window: 'auto',
  });
}

/** A link into Explore over the last hour, for one type (or the busiest types when none is given). */
export function exploreTypeHref(type?: string): string {
  return exploreToHash({ range: { preset: '1h' }, types: type ? [type] : [], metric: 'count', window: 'auto' });
}
