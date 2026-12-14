import { useMemo } from 'react';
import { useAppSelector } from '../../app/hooks';
import { makeSelectSeriesColumns, selectSeriesById } from '../../features/series/selectors';
import { seriesKey } from '../../features/series/seriesSlice';
import { useSeriesUi } from '../status/DataAge';
import { cx } from '../ui';
import { extentPath, liveExtent } from './liveExtent';

// One live series as a pen trace on graph paper: the x-axis moves with gateway time, the line ends at the newest real
// point, and the time since is a shaded gap with its reason (the "no flat line" rule, liveExtent.ts). Small and
// dependency-free: sparklines and the debug preview. Step 4's canvas charts use the same liveExtent.

const W = 1000;
const H = 100;

export function LiveLine({
  sub,
  type,
  spanMs,
  className,
  color,
  compact = false,
  windowMs,
}: {
  sub: string;
  type: string;
  spanMs: number;
  className?: string;
  /** the series' identity colour while live (default: the pen) */
  color?: string;
  /** sparkline: no gap label, no border */
  compact?: boolean;
  /** when given, windows of this size that the data does not cover yet (still being counted) are left out */
  windowMs?: number;
}) {
  const select = useMemo(() => makeSelectSeriesColumns(), []);
  const key = seriesKey(sub, type);
  const [t, v] = useAppSelector((s) => select(s, key));
  const dts = useAppSelector((s) => selectSeriesById(s, key)?.dts ?? null);
  const now = useAppSelector((s) => s.status.gatewayNow);
  const ui = useSeriesUi({ sub, type });

  const e = useMemo(() => {
    let n = t.length;
    if (windowMs !== undefined && dts !== null) while (n > 0 && t[n - 1]! + windowMs > dts) n--;
    return liveExtent(
      n === t.length ? t : t.slice(0, n),
      n === v.length ? v : v.slice(0, n),
      dts,
      now,
      spanMs,
      ui.state,
    );
  }, [t, v, dts, now, spanMs, ui.state, windowMs]);
  const max = useMemo(() => Math.max(1, ...e.points.map(([, y]) => y ?? 0)) * 1.15, [e]);
  const d = extentPath(e, W, H, max);
  const x = (ms: number) => ((ms - e.x0) / (e.x1 - e.x0)) * 100;

  return (
    <div
      className={cx(
        'relative overflow-hidden',
        compact ? undefined : 'bg-graph rounded-field border border-grid',
        className,
      )}
    >
      <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" className="block size-full" aria-hidden="true">
        {e.gap && (
          <rect
            data-testid="gap"
            x={(x(e.gap.from) / 100) * W}
            width={((x(e.gap.to) - x(e.gap.from)) / 100) * W}
            y={0}
            height={H}
            className="fill-paper/80"
          />
        )}
        {e.gap && (
          <line
            x1={(x(e.gap.from) / 100) * W}
            x2={(x(e.gap.from) / 100) * W}
            y1={0}
            y2={H}
            vectorEffect="non-scaling-stroke"
            strokeDasharray="3 3"
            className="stroke-grid-strong"
          />
        )}
        <path
          data-testid="trace"
          d={d}
          fill="none"
          vectorEffect="non-scaling-stroke"
          strokeWidth={compact ? 1.5 : 1.75}
          strokeLinejoin="round"
          style={color && (ui.state === 'live' || ui.state === 'lagging') ? { stroke: color } : undefined}
          className={cx(ui.state === 'live' || ui.state === 'lagging' ? 'stroke-pen' : 'stroke-graphite')}
        />
      </svg>
      {!compact && e.gap?.label && (
        <span
          className="absolute top-1.5 truncate px-2 text-xs text-graphite"
          style={{ left: `${x(e.gap.from)}%`, maxWidth: `${x(e.gap.to) - x(e.gap.from)}%` }}
        >
          {e.gap.label}
        </span>
      )}
    </div>
  );
}
