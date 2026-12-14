import { useId } from 'react';
import type { WireAlert } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { formatClock } from '../../components/status/format';
import { cx } from '../../components/ui';
import { useGetAggregatesQuery, type AggregateRow } from '../explore/exploreApi';
import { exploreHref } from '../explore/exploreUrl';
import { WINDOW_NAMES, type WindowName } from '../explore/range';
import type { Rule } from './alertsApi';

// One live alert as a card that says why it fired: the rule in words, the value against the threshold, and the metric
// over the last 45 minutes with the threshold drawn in and the moment the alert's window started marked.

const LOOKBACK_MS = 45 * 60_000;
const num = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });

const OP_WORDS: Record<string, string> = {
  '>': 'above',
  '>=': 'at or above',
  '<': 'below',
  '<=': 'at or below',
  '==': 'equal to',
  '!=': 'not equal to',
};
const METRIC_WORDS: Record<string, string> = {
  count: 'events',
  value_count: 'events with a value',
  sum: 'sum of values',
  avg: 'average value',
  min: 'smallest value',
  max: 'largest value',
};
const WINDOW_WORDS: Record<string, string> = {
  '1m': 'per minute',
  '5m_s1m': 'over 5 minutes',
  '1h': 'per hour',
};

export const STATE_STYLE: Record<WireAlert['state'], { text: string; dot: string; chip: string }> = {
  FIRING: { text: 'Firing', dot: 'bg-alarm', chip: 'bg-alarm-soft text-alarm' },
  PENDING: { text: 'Pending', dot: 'bg-stale', chip: 'bg-stale-soft text-stale-ink' },
  RESOLVED: { text: 'Resolved', dot: 'bg-live', chip: 'bg-live-soft text-live' },
  OK: { text: 'OK', dot: 'bg-offline', chip: 'bg-paper text-graphite' },
};

/** "checkout.started, average value per minute, above 2 for 2 minutes" */
export function ruleSentence(r: Rule): string {
  const metric = METRIC_WORDS[r.metric] ?? r.metric;
  const per = WINDOW_WORDS[r.window] ?? `per ${r.window}`;
  const op = OP_WORDS[r.op] ?? r.op;
  const hold = r.for_windows > 1 ? ` for ${r.for_windows} windows in a row` : '';
  return `${r.event_type}, ${metric} ${per}, ${op} ${num.format(r.threshold)}${hold}`;
}

/** "12 min", "2 h 5 min", "under a minute" */
export function formatSince(ms: number): string {
  const min = Math.floor(ms / 60_000);
  if (min < 1) return 'under a minute';
  if (min < 60) return `${min} min`;
  const h = Math.floor(min / 60);
  return min % 60 ? `${h} h ${min % 60} min` : `${h} h`;
}

function metricOf(row: AggregateRow, metric: string): number | null {
  switch (metric) {
    case 'count':
      return row.cnt;
    case 'value_count':
      return row.value_cnt;
    case 'sum':
      return row.sum;
    case 'min':
      return row.min;
    case 'max':
      return row.max;
    case 'avg':
      return row.avg;
    default:
      return null;
  }
}

const W = 320;
const H = 88;

/** The metric as a line, the threshold dashed, the side of the threshold that alerts tinted, the alert's start marked. */
function ThresholdChart({
  points,
  threshold,
  op,
  from,
  to,
  at,
  tone,
}: {
  points: [number, number][];
  threshold: number;
  op: string;
  from: number;
  to: number;
  at: number;
  tone: string;
}) {
  const clip = useId();
  const max = Math.max(threshold, ...points.map((p) => p[1])) * 1.15 || 1;
  const x = (t: number) => ((t - from) / (to - from)) * W;
  const y = (v: number) => H - (v / max) * (H - 4) - 2;
  const ty = y(threshold);
  const above = op.startsWith('>');
  const path = points.map(([t, v], i) => `${i ? 'L' : 'M'}${x(t).toFixed(1)},${y(v).toFixed(1)}`).join(' ');
  return (
    <svg
      viewBox={`0 0 ${W} ${H}`}
      preserveAspectRatio="none"
      className="h-22 w-full overflow-visible"
      aria-hidden="true"
    >
      <defs>
        <clipPath id={clip}>
          <rect x="0" width={W} y={above ? 0 : ty} height={above ? ty : H - ty} />
        </clipPath>
      </defs>
      {/* the alerting side of the threshold */}
      <rect x="0" width={W} y={above ? 0 : ty} height={above ? ty : H - ty} className="fill-alarm-soft/60" />
      <line x1="0" x2={W} y1={ty} y2={ty} className="stroke-alarm" strokeWidth="1.25" strokeDasharray="4 4" />
      <line
        x1={x(at)}
        x2={x(at)}
        y1="0"
        y2={H}
        className="stroke-ink/40"
        strokeWidth="1"
        vectorEffect="non-scaling-stroke"
      />
      {path && (
        <>
          <path d={path} fill="none" className="stroke-ink/70" strokeWidth="1.75" vectorEffect="non-scaling-stroke" />
          {/* the same line again, in the alarm colour where it is past the threshold */}
          <path
            d={path}
            fill="none"
            className={tone}
            strokeWidth="2.25"
            clipPath={`url(#${clip})`}
            vectorEffect="non-scaling-stroke"
          />
        </>
      )}
    </svg>
  );
}

export function AlertCard({ alert, rule }: { alert: WireAlert; rule: Rule | undefined }) {
  // the gateway's clock (0 before the first frame: the alert's own time stands in)
  const now = Math.max(
    useAppSelector((s) => s.status.gatewayNow),
    alert.occurred_at,
  );
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  const style = STATE_STYLE[alert.state];
  const titleId = useId();

  // the minute is the cache key: the chart reloads once a minute, not on every clock tick
  const to = Math.ceil(now / 60_000) * 60_000;
  const from = Math.floor((alert.window_start - LOOKBACK_MS) / 60_000) * 60_000;
  const window: WindowName = WINDOW_NAMES.includes(rule?.window as WindowName) ? (rule!.window as WindowName) : '1m';
  const { data } = useGetAggregatesQuery(
    {
      window,
      from: new Date(from).toISOString(),
      to: new Date(to).toISOString(),
      types: rule ? [rule.event_type] : [],
    },
    { skip: !rule },
  );
  const points: [number, number][] = (data?.rows ?? [])
    .filter((r) => r.type === rule?.event_type)
    .map((r): [number, number | null] => [Date.parse(r.window_start), metricOf(r, rule!.metric)])
    .filter((p): p is [number, number] => p[1] !== null)
    .sort((a, b) => a[0] - b[0]);
  const threshold = alert.threshold ?? rule?.threshold ?? null;

  return (
    <article
      aria-labelledby={titleId}
      data-state={alert.state}
      className={cx(
        'flex min-w-0 flex-col rounded-[18px] border bg-sheet p-4',
        alert.state === 'FIRING' ? 'border-alarm/25' : 'border-grid-strong',
      )}
    >
      <div className="flex items-center justify-between gap-2">
        <span
          className={cx('inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 text-xs font-medium', style.chip)}
        >
          <span aria-hidden="true" className={cx('size-1.5 rounded-full', style.dot)} />
          {style.text}
        </span>
        <span className="text-xs text-graphite">{alert.severity}</span>
      </div>
      <h3 id={titleId} className="mt-3 font-medium">
        {alert.rule_name}
      </h3>
      <p className="mt-0.5 text-xs text-graphite">{rule ? ruleSentence(rule) : ' '}</p>

      <p className="mt-3 flex items-baseline gap-2">
        <span className="font-display text-2xl/none tracking-[-0.02em] tabular-nums">
          {alert.value === null ? '–' : num.format(alert.value)}
        </span>
        {threshold !== null && (
          <span className="text-sm text-graphite">
            {rule ? `${OP_WORDS[rule.op] ?? rule.op} ` : 'threshold '}
            {num.format(threshold)}
          </span>
        )}
      </p>

      {rule && threshold !== null && (
        <div className="mt-3">
          {points.length > 1 ? (
            <ThresholdChart
              points={points}
              threshold={threshold}
              op={rule.op}
              from={from}
              to={to}
              at={alert.window_start}
              tone={alert.state === 'RESOLVED' ? 'stroke-live' : 'stroke-alarm'}
            />
          ) : (
            <div className="grid h-22 place-items-center rounded-field bg-paper text-xs text-graphite">
              {data ? 'No data in the last 45 minutes' : 'Loading'}
            </div>
          )}
          <p className="mt-1 flex justify-between text-[11px] text-graphite tabular-nums">
            <span>{formatClock(from, offsetMs)}</span>
            <span>now</span>
          </p>
        </div>
      )}

      <div className="mt-auto flex items-center justify-between gap-3 pt-3 text-xs">
        <span className="text-graphite">
          {style.text} for <span className="text-ink">{formatSince(now - alert.occurred_at)}</span>, since{' '}
          {formatClock(alert.occurred_at, offsetMs)}
        </span>
        <a
          className="shrink-0 font-medium text-pen-deep hover:underline"
          aria-label={`Explore ${alert.rule_name}`}
          href={exploreHref({ at: alert.window_start, type: rule?.event_type, metric: rule?.metric })}
        >
          Explore
        </a>
      </div>
    </article>
  );
}
