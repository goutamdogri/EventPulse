import { TOTAL_TYPE } from '@eventpulse/realtime-protocol';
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
    <section aria-labelledby="fresh-title" className="rounded-sheet border border-grid-strong bg-sheet p-5">
      <h2 id="fresh-title" className="font-display text-xl font-semibold tracking-[-0.01em]">
        Freshness
      </h2>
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
