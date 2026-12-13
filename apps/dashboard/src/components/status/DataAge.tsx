import { useMemo } from 'react';
import { useAppSelector } from '../../app/hooks';
import { makeSelectUiState, type SeriesUi, type UiTarget } from '../../features/realtime/uiState';
import { cx } from '../ui';
import { formatAge, formatClock } from './format';

// How old a series' data is (S9-F8), coloured by the §9.2 state: ink when live, amber when stale, grey when the
// connection is gone or the pipeline stalled. A quiet tenant says so instead of looking broken.

export function useSeriesUi(target: UiTarget): SeriesUi {
  const select = useMemo(() => makeSelectUiState(), []);
  return useAppSelector((s) => select(s, target));
}

const TONE: Record<SeriesUi['state'], string> = {
  live: 'text-ink',
  lagging: 'text-ink',
  unknown: 'text-graphite',
  no_new_data: 'text-graphite',
  stale: 'text-stale-ink font-medium',
  stalled: 'text-graphite',
  offline: 'text-graphite',
};

const SAYS: Record<SeriesUi['state'], string> = {
  live: 'live',
  lagging: 'arriving late',
  unknown: 'freshness unknown',
  no_new_data: 'no new events',
  stale: 'stale',
  stalled: 'pipeline stalled',
  offline: 'not connected',
};

export function DataAge({ target, className }: { target: UiTarget; className?: string }) {
  const ui = useSeriesUi(target);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  const text =
    ui.state === 'no_new_data' && ui.since
      ? `No new events since ${formatClock(ui.since, offsetMs)}`
      : ui.ageS === null
        ? 'No data yet'
        : `${formatAge(ui.ageS)} old`;
  return (
    <span
      data-state={ui.state}
      title={`Data ${SAYS[ui.state]}`}
      className={cx('inline-flex items-center gap-1.5 text-sm whitespace-nowrap', TONE[ui.state], className)}
    >
      {ui.state === 'stale' && <span aria-hidden="true" className="size-1.5 rounded-full bg-stale" />}
      {text}
      <span className="sr-only">, {SAYS[ui.state]}</span>
    </span>
  );
}
