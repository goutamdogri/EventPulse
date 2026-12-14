import { useEffect } from 'react';
import { useAppSelector } from '../../app/hooks';
import { formatClock } from '../../components/status/format';
import { ConnectionBadge } from '../../components/status/ConnectionBadge';
import { LogoMark } from '../../components/Trace';
import { cx } from '../../components/ui';
import { selectLiveAlerts } from '../alerts/alertsSlice';
import { selectKeyLabel } from '../auth/authSlice';
import { useOverviewData } from '../overview/Overview';
import { ThroughputPanel } from '../overview/ThroughputPanel';
import { useRealtimeSubscription } from '../realtime/useRealtimeSubscription';
import { USAGE_SPEC } from './specs';
import { TenantUsagePanel } from './TenantUsagePanel';
import { selectWatched } from './usageSlice';

// Video mode (`#/video`): the demo's one screen for recording at 1920x1080, matching the scenes of
// docs/demo-script.md. Throughput, alerts and every tenant's usage at once, in larger type; no tabs, no sign-out, no
// debug or mock controls. Esc, or the small link in the corner, goes back to the Demo view.

const STATE_DOT = { FIRING: 'bg-alarm', PENDING: 'bg-stale', RESOLVED: 'bg-live', OK: 'bg-offline' } as const;
const STATE_TEXT = { FIRING: 'Firing', PENDING: 'Pending', RESOLVED: 'Resolved', OK: 'OK' } as const;

function VideoAlerts() {
  const alerts = useAppSelector(selectLiveAlerts);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  return (
    <section
      aria-labelledby="video-alerts"
      className="flex min-w-0 flex-col rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
    >
      <h2 id="video-alerts" className="font-display text-3xl font-semibold tracking-[-0.01em]">
        Alerts
      </h2>
      {alerts.length === 0 ? (
        <p className="mt-3 text-lg text-graphite">Nothing firing or pending.</p>
      ) : (
        <ul className="mt-3 flex flex-col">
          {alerts.slice(0, 6).map((a) => (
            <li key={a.key} data-state={a.state} className="flex items-start gap-3 border-t border-grid py-2.5">
              <span aria-hidden="true" className={cx('mt-2 size-3 shrink-0 rounded-full', STATE_DOT[a.state])} />
              <span className="min-w-0">
                <span className="block text-lg font-medium">{a.rule_name}</span>
                <span className="block text-graphite tabular-nums">
                  {STATE_TEXT[a.state]} since {formatClock(a.occurred_at, offsetMs)}
                </span>
              </span>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

export function VideoView() {
  const colors = useOverviewData();
  useRealtimeSubscription(USAGE_SPEC);
  const label = useAppSelector(selectKeyLabel);
  const watched = useAppSelector(selectWatched);

  // larger type for the recording (every rem-based size grows); Esc leaves
  useEffect(() => {
    const root = document.documentElement;
    const before = root.style.fontSize;
    root.style.fontSize = '18px';
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') window.location.hash = '#/demo';
    };
    window.addEventListener('keydown', onKey);
    return () => {
      root.style.fontSize = before;
      window.removeEventListener('keydown', onKey);
    };
  }, []);

  return (
    <div data-testid="video-mode" className="flex min-h-screen flex-col gap-4 px-8 py-4">
      <header className="flex items-center gap-6">
        <span className="flex items-center gap-2.5 font-display text-2xl font-semibold tracking-tight [font-stretch:90%]">
          <LogoMark className="h-5 w-9 text-pen" />
          EventPulse
        </span>
        <span className="text-xl text-ink">{label ?? 'Your tenant'}</span>
        <span className="flex-1" />
        <ConnectionBadge />
        <a href="#/demo" className="text-sm text-graphite underline-offset-3 hover:text-ink hover:underline">
          Leave video mode
        </a>
      </header>
      <div className="grid min-h-0 gap-4 xl:grid-cols-[1fr_26rem]">
        <ThroughputPanel colors={colors} mainHeight={220} />
        <VideoAlerts />
      </div>
      <div className={cx('grid gap-4', watched.length ? 'xl:grid-cols-2' : '')}>
        <TenantUsagePanel title={label ?? 'Your tenant'} large height={170} />
        {watched.slice(0, 1).map((w) => (
          <TenantUsagePanel key={w.label} tenant={w.label} title={w.label} watched={w} large height={170} />
        ))}
      </div>
    </div>
  );
}
