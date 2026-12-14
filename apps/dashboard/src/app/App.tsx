import { useEffect, useState } from 'react';
import { useAppDispatch, useAppSelector } from './hooks';
import { KeyGate } from '../features/auth/KeyGate';
import { selectHasKey, selectKeyLabel, signedOut } from '../features/auth/authSlice';
import { TAB_VIEWS, useHashView, type View } from '../lib/useHashView';
import { FramesDebug } from '../features/realtime/FramesDebug';
import { Overview } from '../features/overview/Overview';
import { AlertsView } from '../features/alerts/AlertsView';
import { AlertBanner } from '../features/alerts/AlertBanner';
import { ALERTS_SPEC } from '../features/alerts/alertsSpec';
import { selectFiringAlerts } from '../features/alerts/alertsSlice';
import { ExploreView } from '../features/explore/ExploreView';
import { useRealtimeSubscription } from '../features/realtime/useRealtimeSubscription';
import { realtimeStarted, realtimeStopped, tenantWatched } from '../features/realtime/realtimeActions';
import { DemoView } from '../features/demo/DemoView';
import { VideoView } from '../features/demo/VideoView';
import { tenantKeys } from '../services/tenantKeys';
import { Button, cx } from '../components/ui';
import { LogoMark } from '../components/Trace';
import { ConnectionBadge } from '../components/status/ConnectionBadge';
import { ReconnectBanner } from '../components/status/ReconnectBanner';

const TITLES: Record<View, string> = {
  overview: 'Overview',
  alerts: 'Alerts',
  explore: 'Explore',
  demo: 'Demo',
  debug: 'Connection',
  video: 'Video mode',
};

const SUBTITLES: Record<View, string> = {
  overview: "Here's how your pipeline is doing right now.",
  alerts: 'Rules that watch your live numbers, and what they did.',
  explore: 'Look back over any range, by event type.',
  demo: 'Watch another tenant next to yours.',
  debug: 'The raw frames on the realtime connection.',
  video: '',
};

const greeting = (h = new Date().getHours()) => (h < 12 ? 'Good morning' : h < 18 ? 'Good afternoon' : 'Good evening');

/** Line icons for the views, drawn on a 20 px grid at 1.5 px, so they sit with the text. */
const ICONS: Record<(typeof TAB_VIEWS)[number], React.ReactNode> = {
  overview: (
    <>
      <rect x="3" y="3" width="6" height="6" rx="1.5" />
      <rect x="11" y="3" width="6" height="6" rx="1.5" />
      <rect x="3" y="11" width="6" height="6" rx="1.5" />
      <rect x="11" y="11" width="6" height="6" rx="1.5" />
    </>
  ),
  alerts: (
    <>
      <path d="M5 13.5V9a5 5 0 0 1 10 0v4.5l1.5 2h-13z" />
      <path d="M8.5 17.5a1.6 1.6 0 0 0 3 0" />
    </>
  ),
  explore: (
    <>
      <circle cx="9" cy="9" r="5.5" />
      <path d="m13 13 4 4" />
    </>
  ),
  demo: (
    <>
      <rect x="2.5" y="4" width="15" height="11" rx="2" />
      <path d="m8.5 7.5 3.5 2-3.5 2z" />
    </>
  ),
};

/** The view tabs: a column in the sidebar, a scrolling row on phones. One nav either way. Collapsed (wide screens
 *  only), each is its icon alone; the name stays as the button's accessible name and as a tooltip. */
function ViewTabs({ view, go, collapsed }: { view: View; go: (v: View) => void; collapsed: boolean }) {
  const firing = useAppSelector(selectFiringAlerts).length;
  return (
    <nav
      aria-label="Views"
      className="order-last -mx-1 flex w-full gap-1 overflow-x-auto px-1 pb-1 [scrollbar-width:none] lg:order-none lg:mx-0 lg:mt-8 lg:flex-col lg:px-0"
    >
      {TAB_VIEWS.map((v) => (
        <button
          key={v}
          type="button"
          aria-current={v === view ? 'page' : undefined}
          title={collapsed ? TITLES[v] : undefined}
          onClick={() => go(v)}
          className={cx(
            'relative flex shrink-0 cursor-pointer items-center gap-3 rounded-full px-4 py-2.5 text-left transition-colors',
            collapsed && 'lg:mx-auto lg:size-11 lg:justify-center lg:px-0 lg:py-0',
            v === view ? 'bg-ink text-sheet' : 'text-graphite hover:bg-paper hover:text-ink',
          )}
        >
          <svg
            aria-hidden="true"
            viewBox="0 0 20 20"
            className="size-[18px] shrink-0"
            fill="none"
            stroke="currentColor"
            strokeWidth="1.5"
            strokeLinejoin="round"
            strokeLinecap="round"
          >
            {ICONS[v as (typeof TAB_VIEWS)[number]]}
          </svg>
          <span className={cx('whitespace-nowrap', collapsed && 'lg:sr-only')}>{TITLES[v]}</span>
          {v === 'alerts' && firing > 0 && (
            <>
              <span className="sr-only">, {firing} firing</span>
              <span
                aria-hidden="true"
                className={cx(
                  'ml-auto rounded-full bg-alarm px-2 py-px text-xs font-medium text-sheet',
                  collapsed && 'lg:hidden',
                )}
              >
                {firing}
              </span>
              {collapsed && (
                <span
                  aria-hidden="true"
                  className="absolute top-1.5 right-1.5 hidden size-2.5 rounded-full bg-alarm ring-2 ring-sheet lg:block"
                />
              )}
            </>
          )}
        </button>
      ))}
    </nav>
  );
}

const SIDEBAR_KEY = 'ep.dashboard.sidebar';

/** The sidebar's collapsed state, kept across reloads (a layout preference, nothing secret). */
function useCollapsed(): [boolean, () => void] {
  const [collapsed, setCollapsed] = useState(() => {
    try {
      return localStorage.getItem(SIDEBAR_KEY) === 'collapsed';
    } catch {
      return false;
    }
  });
  useEffect(() => {
    try {
      localStorage.setItem(SIDEBAR_KEY, collapsed ? 'collapsed' : 'open');
    } catch {
      // storage unavailable: the choice lasts until reload
    }
  }, [collapsed]);
  return [collapsed, () => setCollapsed((c) => !c)];
}

export function App() {
  const dispatch = useAppDispatch();
  const hasKey = useAppSelector(selectHasKey);
  const label = useAppSelector(selectKeyLabel);
  const [view, go] = useHashView();
  const [collapsed, toggleSidebar] = useCollapsed();

  // one realtime connection for the whole shell; views only declare subscriptions (useRealtimeSubscription)
  useEffect(() => {
    if (!hasKey) return;
    dispatch(realtimeStarted());
    // tenants watched before a reload (their keys survive in this tab's sessionStorage)
    for (const l of tenantKeys.labels()) dispatch(tenantWatched({ label: l }));
    return () => {
      dispatch(realtimeStopped());
    };
  }, [hasKey, dispatch]);
  // the alerts channel for the whole shell: the firing banner shows on every view
  useRealtimeSubscription(hasKey ? ALERTS_SPEC : null);

  if (!hasKey) return <KeyGate />;

  if (view === 'video')
    return (
      <>
        <div aria-live="polite" className="empty:hidden">
          <ReconnectBanner />
        </div>
        <VideoView />
      </>
    );

  return (
    <div
      className={cx(
        'min-h-screen lg:grid lg:gap-4 lg:p-4 lg:transition-[grid-template-columns] lg:duration-300 lg:ease-out',
        collapsed ? 'lg:grid-cols-[4.75rem_minmax(0,1fr)]' : 'lg:grid-cols-[16rem_minmax(0,1fr)]',
      )}
    >
      {/* the sidebar: brand, views, and who is signed in; on phones a top bar with the views below */}
      <aside
        id="sidebar"
        className={cx(
          'flex flex-wrap items-center gap-x-3 gap-y-3 border-b border-grid-strong bg-sheet/90 px-4 pt-3 pb-2 backdrop-blur',
          'lg:sticky lg:top-4 lg:h-[calc(100vh-2rem)] lg:flex-col lg:flex-nowrap lg:items-stretch lg:overflow-hidden',
          'lg:rounded-sheet lg:border lg:py-4 lg:shadow-card',
          collapsed ? 'lg:px-3' : 'lg:px-4',
        )}
      >
        <div className={cx('flex flex-1 items-center gap-2 lg:flex-none', collapsed && 'lg:flex-col lg:gap-4')}>
          <span
            className={cx(
              'flex items-center gap-2.5 font-display text-lg font-semibold tracking-tight',
              !collapsed && 'lg:px-2 lg:pt-1',
            )}
          >
            <span className="grid size-8 shrink-0 place-items-center rounded-full bg-ink">
              <LogoMark className="h-2.5 w-4.5 text-pen" />
            </span>
            <span className={cx('whitespace-nowrap', collapsed && 'lg:sr-only')}>EventPulse</span>
          </span>
          <button
            type="button"
            onClick={toggleSidebar}
            aria-controls="sidebar"
            aria-expanded={!collapsed}
            aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            className={cx(
              'hidden size-8 shrink-0 cursor-pointer place-items-center rounded-full text-graphite transition-colors hover:bg-paper hover:text-ink lg:grid',
              !collapsed && 'ml-auto',
            )}
          >
            <svg
              aria-hidden="true"
              viewBox="0 0 20 20"
              className="size-[18px]"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              strokeLinecap="round"
              strokeLinejoin="round"
            >
              <rect x="2.5" y="3.5" width="15" height="13" rx="2.5" />
              <path d="M7.5 3.5v13" />
              <path d={collapsed ? 'm11 8 2 2-2 2' : 'm13 8-2 2 2 2'} />
            </svg>
          </button>
        </div>

        <ViewTabs view={view} go={go} collapsed={collapsed} />

        <div
          className={cx(
            'flex items-center gap-3 lg:mt-auto lg:flex-col lg:items-stretch lg:gap-3',
            !collapsed && 'lg:rounded-[18px] lg:bg-paper lg:p-4',
          )}
        >
          <div className={cx('hidden', !collapsed && 'lg:block')}>
            <p className="text-xs text-graphite">Signed in with</p>
            <p className="mt-0.5 truncate font-medium">{label ?? 'Tenant key'}</p>
          </div>
          <Button
            title={collapsed ? 'Sign out' : undefined}
            className={cx(
              'whitespace-nowrap',
              collapsed ? 'lg:mx-auto lg:grid lg:size-11 lg:place-items-center lg:p-0' : 'lg:w-full',
            )}
            onClick={() => dispatch(signedOut())}
          >
            <svg
              aria-hidden="true"
              viewBox="0 0 20 20"
              className={cx('hidden size-[18px]', collapsed && 'lg:block')}
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              strokeLinecap="round"
              strokeLinejoin="round"
            >
              <path d="M8 4H5.5A1.5 1.5 0 0 0 4 5.5v9A1.5 1.5 0 0 0 5.5 16H8M12.5 6.5 16 10l-3.5 3.5M16 10H8" />
            </svg>
            <span className={cx(collapsed && 'lg:sr-only')}>Sign out</span>
          </Button>
        </div>
      </aside>

      <main className="min-w-0 px-4 py-6 sm:px-8 lg:px-6 lg:py-4">
        {/* connection and pipeline banner, firing alerts */}
        <div aria-live="polite" className="empty:hidden">
          <ReconnectBanner />
        </div>

        <div className="mt-6 flex flex-wrap items-center justify-between gap-x-6 gap-y-3 first:mt-2">
          <h1 className="font-display text-[2.5rem]/[1.05] font-normal tracking-[-0.035em] sm:text-5xl">
            {TITLES[view]}
          </h1>
          <div className="flex items-center gap-2">
            <span className="rounded-full border border-grid-strong bg-sheet px-3.5 py-1.5">
              <ConnectionBadge />
            </span>
            {/* firing alerts: a bell with a count; announced from here */}
            <span aria-live="polite">
              <AlertBanner onAlertsView={view === 'alerts'} />
            </span>
          </div>
        </div>
        <p className="mt-2 text-graphite">
          {view === 'overview' ? `${greeting()}. ${SUBTITLES.overview}` : SUBTITLES[view]}
        </p>
        {view === 'debug' ? (
          <FramesDebug />
        ) : view === 'overview' ? (
          <Overview />
        ) : view === 'alerts' ? (
          <AlertsView />
        ) : view === 'explore' ? (
          <ExploreView />
        ) : (
          <DemoView />
        )}
      </main>
    </div>
  );
}
