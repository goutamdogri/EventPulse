import { useRef } from 'react';
import { useAppSelector } from '../../app/hooks';
import { Button, cx } from '../../components/ui';
import { formatCount } from '../overview/chartModel';
import { useElementSize } from '../overview/hooks';
import { USAGE_POLL_MS, useGetUsageQuery } from './demoApi';
import { UsageChart, USAGE_SERIES } from './UsageChart';
import { SELF, selectUsageOf, type WatchedTenant } from './usageSlice';
import { useMarkers } from './useMarkers';

// One tenant's ingest: what it sends per second and what was refused (live, the `usage` channel), and its totals for
// today (GET /v1/usage, polled). For the signed-in tenant, or a watched one (its own connection, its own key).

const PHASE: Record<WatchedTenant['phase'], { text: string; dot: string }> = {
  idle: { text: 'Not connected', dot: 'bg-offline' },
  ticketing: { text: 'Connecting', dot: 'bg-stale' },
  connecting: { text: 'Connecting', dot: 'bg-stale' },
  open: { text: 'Live', dot: 'bg-live' },
  backoff: { text: 'Reconnecting', dot: 'bg-stale' },
  stopped: { text: 'Stopped', dot: 'bg-alarm' },
};

function watchedStatus(w: WatchedTenant) {
  if (w.phase === 'stopped' && w.stopReason === 'bad_key') return { text: 'Key rejected', dot: 'bg-alarm' };
  if (w.phase === 'stopped' && w.stopReason === 'forbidden') return { text: 'Not allowed', dot: 'bg-alarm' };
  return PHASE[w.phase];
}

/** marker lines cover a little more than the chart, so a phase that just scrolled in already has its line */
const MARKER_SPAN_MS = 10 * 60_000;

export function TenantUsagePanel({
  tenant,
  title,
  watched,
  onRemove,
  large = false,
  height = 220,
}: {
  /** a watched tenant's label; none: the signed-in tenant */
  tenant?: string;
  title: string;
  watched?: WatchedTenant;
  onRemove?: () => void;
  large?: boolean;
  height?: number;
}) {
  const usage = useAppSelector((s) => selectUsageOf(s, tenant ?? SELF));
  const gatewayNow = useAppSelector((s) => s.status.gatewayNow);
  const box = useRef<HTMLDivElement>(null);
  const { width } = useElementSize(box, { width: 640, height });
  const markers = useMarkers(MARKER_SPAN_MS, tenant);
  const canRead = !watched || watched.phase !== 'stopped';
  const days = useGetUsageQuery(tenant ? { tenant } : {}, {
    pollingInterval: USAGE_POLL_MS,
    skipPollingIfUnfocused: true,
    skip: !canRead,
  });
  const today = days.data?.days.at(-1);
  const rows = usage?.rows ?? [];
  const last = rows.at(-1);
  // before the first clock tick: the newest second's end
  const now = gatewayNow || (last ? last.ts + 1000 : 0);
  const lastNull = last && last.accepted === null && last.rate_limited === null && last.payload_rejected === null;
  const status = watched ? watchedStatus(watched) : null;
  const titleId = `usage-${tenant ?? 'self'}`;

  return (
    <section
      aria-labelledby={titleId}
      data-tenant={tenant ?? SELF}
      className="flex min-w-0 flex-col rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
    >
      <div className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <h2
          id={titleId}
          className={cx('font-display font-semibold tracking-[-0.01em]', large ? 'text-3xl' : 'text-xl')}
        >
          {title}
        </h2>
        <span className="flex items-center gap-3 text-sm text-graphite">
          {status && (
            <span className="flex items-center gap-2" data-testid="watched-status">
              <span aria-hidden="true" className={cx('size-2 rounded-full', status.dot)} />
              {status.text}
            </span>
          )}
          {onRemove && (
            <Button onClick={onRemove} aria-label={`Stop watching ${title}`}>
              Remove
            </Button>
          )}
        </span>
      </div>

      {/* the readouts are the legend: each series' colour next to its name and its last second */}
      <dl className={cx('mt-3 grid grid-cols-3 gap-4', large ? 'text-lg' : 'text-sm')}>
        {USAGE_SERIES.map((k) => (
          <div key={k.key} className="min-w-0">
            <dt className="flex items-start gap-2 text-graphite">
              <span
                aria-hidden="true"
                className="mt-1 size-2.5 shrink-0 rounded-[3px]"
                style={{ background: k.color }}
              />
              <span className="leading-tight">{k.label}</span>
            </dt>
            <dd
              className={cx('mt-0.5 font-display font-semibold tabular-nums', large ? 'text-4xl' : 'text-2xl')}
              data-series={k.key}
            >
              {!last || lastNull ? '–' : formatCount(last[k.key] ?? 0)}
              <span className={cx('ml-1 font-sans font-normal text-graphite', large ? 'text-lg' : 'text-sm')}>/s</span>
            </dd>
          </div>
        ))}
      </dl>
      {lastNull && <p className="mt-1 text-sm text-graphite">Usage unavailable for the last second.</p>}

      <div ref={box} className="mt-4 min-w-0">
        {!canRead ? (
          <p className="grid place-items-center text-sm text-graphite" style={{ height }}>
            This tenant's key was not accepted. Remove it and add the right key.
          </p>
        ) : rows.length === 0 ? (
          <p className="grid place-items-center text-sm text-graphite" style={{ height }}>
            Waiting for the first second of usage.
          </p>
        ) : (
          <UsageChart
            rows={rows}
            windowS={usage?.windowS ?? 120}
            now={now}
            markers={markers}
            width={width}
            height={height}
            name={title}
            large={large}
          />
        )}
      </div>

      {today && (
        <p className={cx('mt-3 text-graphite', large ? 'text-base' : 'text-sm')}>
          Today (UTC): <span className="text-ink tabular-nums">{formatCount(today.accepted)}</span> accepted,{' '}
          <span className="text-ink tabular-nums">{formatCount(today.rate_limited)}</span> rate limited,{' '}
          <span className="text-ink tabular-nums">{formatCount(today.payload_rejected)}</span> rejected.
        </p>
      )}
    </section>
  );
}
