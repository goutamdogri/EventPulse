import { useAppSelector } from '../../app/hooks';
import { selectBanner, type Banner } from '../../features/realtime/uiState';
import { cx } from '../ui';
import { formatClock, formatWait } from './format';

// The one banner under the header (S9-F8): what is wrong with the live view and what happens next. Priority: no
// access, reconnecting, offline, pipeline stalled, lagging, status unknown. Rendered inside the shell's aria-live
// region, so a change is announced once.

function message(b: Banner, offsetMs: number): { text: string; detail?: string; tone: 'alarm' | 'wait' | 'note' } {
  switch (b.kind) {
    case 'no_access':
      return b.reason === 'forbidden'
        ? { text: 'This key may not open a live view.', detail: 'Ask for a key with realtime access.', tone: 'alarm' }
        : { text: 'The key was not accepted.', tone: 'alarm' };
    case 'reconnecting':
      return {
        text:
          b.retryInMs !== null
            ? `Connection lost. Reconnecting ${formatWait(b.retryInMs)}.`
            : 'Connection lost. Reconnecting.',
        detail:
          b.attempt > 1 ? `Attempt ${b.attempt}. Values are shown with their age.` : 'Values are shown with their age.',
        tone: 'wait',
      };
    case 'offline':
      return {
        text: 'No word from the gateway.',
        detail: 'Reconnecting. Values are shown with their age.',
        tone: 'wait',
      };
    case 'stalled':
      return {
        text: b.since ? `Pipeline stalled since ${formatClock(b.since, offsetMs)}.` : 'Pipeline stalled.',
        detail: 'Values are correct up to then, but not moving.',
        tone: 'alarm',
      };
    case 'lagging':
      return { text: 'Catching up.', detail: 'The pipeline is behind; values arrive late.', tone: 'wait' };
    case 'unknown':
      return {
        text: 'Pipeline status unknown.',
        detail: 'Values are shown, but freshness cannot be confirmed.',
        tone: 'note',
      };
  }
}

export function ReconnectBanner() {
  const banner = useAppSelector(selectBanner);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  if (!banner) return null;
  const m = message(banner, offsetMs);
  return (
    <div
      data-testid="status-banner"
      data-kind={banner.kind}
      className={cx(
        'border-b',
        m.tone === 'alarm' && 'border-alarm/30 bg-alarm-soft',
        m.tone === 'wait' && 'border-stale/30 bg-stale-soft',
        m.tone === 'note' && 'border-grid-strong bg-sheet',
      )}
    >
      <p className="mx-auto flex max-w-7xl flex-wrap items-baseline gap-x-3 gap-y-0.5 px-4 py-2.5 text-sm sm:px-8">
        <span
          aria-hidden="true"
          className={cx(
            'size-2 shrink-0 translate-y-[-1px] self-center rounded-full',
            m.tone === 'alarm' ? 'bg-alarm' : m.tone === 'wait' ? 'bg-stale' : 'bg-offline',
          )}
        />
        <span className="font-medium text-ink">{m.text}</span>
        {m.detail && <span className="text-graphite">{m.detail}</span>}
      </p>
    </div>
  );
}
