import { useAppSelector } from '../../app/hooks';
import { selectBanner } from '../../features/realtime/uiState';
import { cx } from '../ui';

// The header's connection status (S9-F8): one dot and one word, plus the transport and gateway on wide screens.
// The banner (ReconnectBanner) says why and what happens next; this only says where things stand.

const TRANSPORT = { ws: 'WebSocket', sse: 'Server-Sent Events', mock: 'Mock gateway' } as const;

export function ConnectionBadge() {
  const c = useAppSelector((s) => s.connection);
  const banner = useAppSelector(selectBanner);

  let text: string;
  let dot: string;
  if (!c.running || c.phase === 'idle') [text, dot] = ['Not connected', 'bg-offline'];
  else if (c.phase === 'stopped') [text, dot] = ['No access', 'bg-alarm'];
  else if (c.phase === 'open' && banner?.kind === 'offline') [text, dot] = ['Offline', 'bg-offline'];
  else if (c.phase === 'open') [text, dot] = ['Live', 'bg-live'];
  else if (c.attempt > 0) [text, dot] = ['Reconnecting', 'bg-stale'];
  else [text, dot] = ['Connecting', 'bg-stale'];

  return (
    <span className="flex items-center gap-2 text-sm whitespace-nowrap text-graphite" data-testid="connection-badge">
      <span aria-hidden="true" className={cx('size-2 rounded-full', dot)} />
      <span className={cx(text === 'Live' ? 'text-ink' : undefined)}>{text}</span>
      {c.phase === 'open' && c.instance && (
        <span className="hidden text-graphite lg:inline">
          {TRANSPORT[c.transport]}, gateway {c.instance}
        </span>
      )}
    </span>
  );
}
