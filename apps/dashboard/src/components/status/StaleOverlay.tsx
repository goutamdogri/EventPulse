import type { PropsWithChildren } from 'react';
import type { UiTarget } from '../../features/realtime/uiState';
import { cx } from '../ui';
import { useSeriesUi } from './DataAge';
import { formatAge } from './format';

// Greys a chart whose data is not current (stale, stalled, offline) and says why, with the data's age (S9-F8).
// Values stay readable: grey means "true, but not now", never "gone".

export function StaleOverlay({
  target,
  children,
  className,
}: PropsWithChildren<{ target: UiTarget; className?: string }>) {
  const ui = useSeriesUi(target);
  const dim = ui.state === 'stale' || ui.state === 'stalled' || ui.state === 'offline';
  const age = ui.ageS !== null ? `, ${formatAge(ui.ageS)} old` : '';
  const label =
    ui.state === 'stale' ? `Stale${age}` : ui.state === 'stalled' ? `Pipeline stalled${age}` : `Not connected${age}`;
  return (
    <div className={cx('relative', className)} data-dimmed={dim || undefined}>
      <div className={cx('transition-[opacity,filter] duration-300', dim && 'opacity-45 grayscale')}>{children}</div>
      {dim && (
        <span
          className={cx(
            'absolute top-2 right-2 rounded-field border px-2 py-0.5 text-xs',
            ui.state === 'stale'
              ? 'border-stale/40 bg-stale-soft text-stale-ink'
              : 'border-grid-strong bg-sheet text-graphite',
          )}
        >
          {label}
        </span>
      )}
    </div>
  );
}
