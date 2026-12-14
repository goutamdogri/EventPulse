import { FRESHNESS_SLO_S, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { DataAge } from '../../components/status/DataAge';
import { formatAge, formatClock } from '../../components/status/format';
import { cx } from '../../components/ui';
import { STATUS_POLL_MS, useGetRealtimeStatusQuery } from './overviewApi';
import { OVERVIEW_TOTAL } from './specs';

// How fresh the numbers are: the pipeline as the gateway sees it (live, from the stream), the newest watermark and the
// prober's end-to-end freshness (GET /v1/realtime/status every 10 s), and the age of "All types".

const PIPELINE: Record<string, { text: string; dot: string }> = {
  live: { text: 'Live', dot: 'bg-live' },
  lagging: { text: 'Catching up', dot: 'bg-stale' },
  stalled: { text: 'Stalled', dot: 'bg-alarm' },
  unknown: { text: 'Unknown', dot: 'bg-offline' },
};

function Item({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="flex items-baseline justify-between gap-4 border-t border-grid py-2.5 first:border-t-0">
      <dt className="text-graphite">{label}</dt>
      <dd className="text-right tabular-nums">{children}</dd>
    </div>
  );
}

const seconds = (s: number | null | undefined) => (s === null || s === undefined ? '–' : formatAge(s));

/**
 * Event to chart against the freshness target, on one scale from 0 to twice the target: a bar to the slowest 1%, a
 * mark at the typical time, a line at the target. Past the scale the bar stops at its end and says so in the label.
 */
export function FreshnessScale({ p50, p99 }: { p50: number; p99: number }) {
  const max = 2 * FRESHNESS_SLO_S;
  const at = (v: number) => `${(Math.min(v, max) / max) * 100}%`;
  const over = p99 > FRESHNESS_SLO_S;
  return (
    <figure className="mt-4">
      <div
        // a picture made of boxes, named as one image (an <img> cannot hold them)
        // eslint-disable-next-line jsx-a11y/prefer-tag-over-role
        role="img"
        aria-label={`Event to chart: typically ${formatAge(p50)}, slowest 1% ${formatAge(p99)}, target ${FRESHNESS_SLO_S} s`}
        className="relative h-9"
      >
        <div className="absolute inset-x-0 top-3 h-3 rounded-full bg-paper" />
        <div
          className={cx('absolute top-3 left-0 h-3 rounded-full', over ? 'bg-stale/60' : 'bg-live/35')}
          style={{ width: at(p99) }}
        />
        <div
          className={cx('absolute top-2 h-5 w-1 -translate-x-1/2 rounded-full', over ? 'bg-stale' : 'bg-live')}
          style={{ left: at(p50) }}
        />
        <div className="absolute top-0 bottom-0 w-px bg-ink/70" style={{ left: at(FRESHNESS_SLO_S) }} />
      </div>
      <figcaption className="mt-1 flex justify-between text-xs text-graphite tabular-nums">
        <span>0 s</span>
        <span className="text-ink">{FRESHNESS_SLO_S} s target</span>
        <span>{max} s</span>
      </figcaption>
    </figure>
  );
}

export function FreshnessPanel() {
  const pipeline = useAppSelector((s) => s.status.pipeline);
  const now = useAppSelector((s) => s.status.gatewayNow);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  const { data, isError } = useGetRealtimeStatusQuery(undefined, {
    pollingInterval: STATUS_POLL_MS,
    skipPollingIfUnfocused: true,
  });
  const p = PIPELINE[pipeline ?? 'unknown']!;
  const wm = data?.watermark_ms ?? null;

  return (
    <section
      aria-labelledby="fresh-title"
      className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
    >
      <h2 id="fresh-title" className="font-display text-[17px] font-medium tracking-[-0.01em]">
        Freshness
      </h2>
      {typeof data?.freshness?.p50_s === 'number' && typeof data.freshness.p99_s === 'number' && (
        <FreshnessScale p50={data.freshness.p50_s} p99={data.freshness.p99_s} />
      )}
      <dl className="mt-3 text-sm">
        <Item label="Pipeline">
          <span className="inline-flex items-center gap-2">
            <span aria-hidden="true" className={cx('size-2 rounded-full', p.dot)} />
            {p.text}
          </span>
        </Item>
        <Item label="All types">
          <DataAge target={{ sub: OVERVIEW_TOTAL.id, type: TOTAL_TYPE }} />
        </Item>
        <Item label="Event to chart, typical">{seconds(data?.freshness?.p50_s)}</Item>
        <Item label="Event to chart, slowest 1%">{seconds(data?.freshness?.p99_s)}</Item>
        <Item label="Complete up to">
          {wm === null ? (
            '–'
          ) : (
            <span title="The watermark: every event before this time is counted">
              {formatClock(wm, offsetMs)}
              {now > wm && <span className="text-graphite"> ({formatAge((now - wm) / 1000)} ago)</span>}
            </span>
          )}
        </Item>
      </dl>
      {isError && <p className="mt-2 text-sm text-graphite">Freshness figures are unavailable right now.</p>}
    </section>
  );
}
