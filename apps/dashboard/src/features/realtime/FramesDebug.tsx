import { Suspense, lazy, useEffect, useRef, useState } from 'react';
import type { ServerFrame } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import type { ConnectionState } from '../../realtime/connection';
import type { SubscribeSpec } from '../../realtime/transport';
import type { MockGateway } from '../../realtime/mock';
import { cx } from '../../components/ui';
import { selectConnection } from './connectionSlice';
import { realtimeTap } from './realtimeMiddleware';
import { useRealtimeSubscription } from './useRealtimeSubscription';
import { ALERTS_SPEC } from '../alerts/alertsSpec';
import { USAGE_SPEC } from '../demo/specs';
import { DataAge } from '../../components/status/DataAge';
import { StaleOverlay } from '../../components/status/StaleOverlay';
import { LiveLine } from '../../components/charts/LiveLine';

// #/debug: the realtime connection's state and raw frames, plus how often the store is updated (dashboard plan
// steps 1 and 2). The connection belongs to the realtime middleware; this view only subscribes, like any view, and
// reads raw frames from the middleware's debug tap (never from Redux).

const KEEP = 150;

/** What the page subscribes to: one series, the alerts and the usage channel. */
const SUBS: SubscribeSpec[] = [
  { id: 'agg', channel: 'aggregates', metric: 'count', window: '1m', types: ['checkout.started', 'order.placed'] },
  ALERTS_SPEC, // the shell's own alerts subscription (ref-counted: shared, not a second one)
  USAGE_SPEC,
];

// `MODE` is a build-time constant: outside mock mode the import is dead code and no chunk is emitted
const MockFaults =
  import.meta.env.MODE === 'mock'
    ? lazy(() => import('./MockFaults').then((m) => ({ default: m.MockFaults })))
    : () => null;

interface Row {
  n: number;
  at: number;
  frame: ServerFrame;
}

const PHASE_TEXT: Record<ConnectionState['phase'], string> = {
  idle: 'Not connected',
  ticketing: 'Getting a ticket',
  connecting: 'Connecting',
  open: 'Connected',
  backoff: 'Reconnecting',
  stopped: 'Stopped',
};

const STOP_TEXT = {
  forbidden: 'this key may not open a live connection',
  bad_key: 'the key was not accepted',
};

/** Store updates (framesFlushed) and frames in, per second, from the middleware's tap. */
function useFlushRate(): { flushes: number; frames: number } {
  const [rate, setRate] = useState({ flushes: 0, frames: 0 });
  useEffect(() => {
    let flushes = 0;
    let frames = 0;
    const off = realtimeTap.onFlush((n) => {
      flushes++;
      frames += n;
    });
    const id = setInterval(() => {
      setRate({ flushes, frames });
      flushes = frames = 0;
    }, 1000);
    return () => {
      off();
      clearInterval(id);
    };
  }, []);
  return rate;
}

export function FramesDebug() {
  useRealtimeSubscription(SUBS[0]!);
  useRealtimeSubscription(SUBS[1]!);
  useRealtimeSubscription(SUBS[2]!);
  const state = useAppSelector(selectConnection);
  const offset = useAppSelector((s) => s.status.offsetMs);
  const resyncingAgg = useAppSelector((s) =>
    Object.entries(s.series.subs)
      .filter(([, m]) => m.resyncing)
      .map(([k]) => k)
      .join(', '),
  );
  const resyncingAl = useAppSelector((s) => s.alerts.resyncing);
  const resyncingUs = useAppSelector((s) => s.usage.byTenant['']?.resyncing ?? false);
  const resyncing = [resyncingAgg, resyncingAl && ALERTS_SPEC.id, resyncingUs && USAGE_SPEC.id]
    .filter(Boolean)
    .join(', ');
  const rate = useFlushRate();
  const [rows, setRows] = useState<Row[]>([]);
  const [mock, setMock] = useState<MockGateway | undefined>();
  const counter = useRef(0);

  useEffect(() => {
    if (import.meta.env.MODE !== 'mock') return;
    let live = true;
    void import('../../realtime/mock').then((m) => live && setMock(m.sharedMockGateway()));
    return () => {
      live = false;
    };
  }, []);

  useEffect(
    () =>
      realtimeTap.onFrame((frame, at) => {
        const row = { n: ++counter.current, at, frame };
        setRows((r) => [row, ...r].slice(0, KEEP));
      }),
    [],
  );

  return (
    <div className="mt-6 grid gap-6 lg:grid-cols-[18rem_1fr]">
      <aside className="flex flex-col gap-6">
        <section
          aria-label="Connection state"
          className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
        >
          <p className="flex items-center gap-2 font-medium">
            <span
              aria-hidden="true"
              className={cx(
                'size-2 rounded-full',
                state.phase === 'open' ? 'bg-live' : state.phase === 'stopped' ? 'bg-alarm' : 'bg-stale',
              )}
            />
            {PHASE_TEXT[state.phase]}
          </p>
          {state.phase === 'backoff' && state.retryInMs !== undefined && (
            <p className="mt-1 text-sm text-graphite">next try in {(state.retryInMs / 1000).toFixed(1)} s</p>
          )}
          {state.phase === 'stopped' && state.stopReason && (
            <p className="mt-1 text-sm text-alarm">Stopped because {STOP_TEXT[state.stopReason]}.</p>
          )}
          <dl className="mt-4 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-sm">
            <dt className="text-graphite">Transport</dt>
            <dd>
              {state.transport === 'sse'
                ? 'Server-Sent Events'
                : state.transport === 'mock'
                  ? 'Mock gateway'
                  : 'WebSocket'}
            </dd>
            <dt className="text-graphite">Gateway</dt>
            <dd>{state.instance ?? 'none yet'}</dd>
            <dt className="text-graphite">Failed tries</dt>
            <dd>{state.attempt ?? 0}</dd>
            <dt className="text-graphite">Last close</dt>
            <dd>
              {state.lastClose
                ? `${state.lastClose.code ?? 'no code'}, ${state.lastClose.action.replaceAll('_', ' ')}`
                : 'none'}
            </dd>
            <dt className="text-graphite">Clock offset</dt>
            <dd>{offset} ms</dd>
            <dt className="text-graphite">Resyncing</dt>
            <dd>{resyncing || 'none'}</dd>
            <dt className="text-graphite">Store updates</dt>
            <dd>{rate.flushes} per second</dd>
            <dt className="text-graphite">Frames in</dt>
            <dd>{rate.frames} per second</dd>
          </dl>
        </section>
        {mock && (
          <Suspense>
            <MockFaults gw={mock} />
          </Suspense>
        )}
      </aside>

      <div className="flex min-w-0 flex-col gap-6">
        <LivePreview />
        <section
          aria-label="Frames received"
          className="min-w-0 overflow-x-auto rounded-sheet border border-grid-strong/70 bg-sheet shadow-card"
        >
          <p className="border-b border-grid px-5 py-3 text-sm text-graphite">
            Newest first, the last {KEEP}. Duplicates and frames after a gap never reach this list.
          </p>
          <ol className="divide-y divide-grid text-sm">
            {rows.map((r) => (
              <li key={r.n}>
                <details className="group">
                  <summary className="grid cursor-pointer grid-cols-[6.5rem_5.5rem_3rem_3.5rem_1fr] items-baseline gap-3 px-5 py-1.5 hover:bg-paper">
                    <span className="text-graphite">{clock(r.at)}</span>
                    <span className={cx('font-medium', TONE[r.frame.type])}>{r.frame.type}</span>
                    <span className="text-graphite">{'sub' in r.frame ? r.frame.sub : ''}</span>
                    <span className="text-right">
                      {'seq' in r.frame && typeof r.frame.seq === 'number' ? r.frame.seq : ''}
                    </span>
                    <span className="truncate text-graphite">{summary(r.frame)}</span>
                  </summary>
                  <pre className="overflow-x-auto bg-paper px-5 py-3 text-xs leading-relaxed text-ink">
                    {JSON.stringify(r.frame, null, 2)}
                  </pre>
                </details>
              </li>
            ))}
          </ol>
        </section>
      </div>
    </div>
  );
}

/** The `agg` subscription's series as the views will show them: data age, the trace, the stale overlay (step 3). */
function LivePreview() {
  const types = (SUBS[0] as { types: string[] }).types;
  return (
    <section aria-label="Live preview" className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5">
      <div className="flex items-baseline justify-between gap-4">
        <p className="font-medium">Live preview</p>
        <DataAge target={{ sub: 'agg' }} />
      </div>
      <p className="mt-1 text-sm text-graphite">Events per minute, last 10 minutes, as the views will draw them.</p>
      <div className="mt-4 grid gap-4 sm:grid-cols-2">
        {types.map((t) => (
          <div key={t}>
            <div className="mb-1.5 flex items-baseline justify-between gap-3 text-sm">
              <span className="truncate">{t}</span>
              <DataAge target={{ sub: 'agg', type: t }} />
            </div>
            <StaleOverlay target={{ sub: 'agg', type: t }}>
              <LiveLine sub="agg" type={t} spanMs={10 * 60_000} className="h-24" />
            </StaleOverlay>
          </div>
        ))}
      </div>
    </section>
  );
}

const TONE: Partial<Record<ServerFrame['type'], string>> = {
  error: 'text-alarm',
  resync: 'text-alarm',
  goaway: 'text-stale',
  idle: 'text-graphite',
  snapshot: 'text-pen',
};

function clock(ms: number): string {
  const d = new Date(ms);
  return `${d.toLocaleTimeString([], { hour12: false })}.${String(d.getMilliseconds()).padStart(3, '0')}`;
}

function summary(f: ServerFrame): string {
  switch (f.type) {
    case 'hello':
      return `session ${f.session}, boot ${f.boot}, heartbeat ${f.heartbeat_ms / 1000} s`;
    case 'status':
      return `pipeline ${f.pipeline}${f.freshness?.p99_s != null ? `, p99 freshness ${f.freshness.p99_s} s` : ''}`;
    case 'snapshot':
      return `${f.data.length} rows${f.reason ? `, because ${f.reason.replaceAll('_', ' ')}` : ''}`;
    case 'update':
      return `${f.data.length} changed${f.remove?.length ? `, ${f.remove.length} removed` : ''}`;
    case 'resync':
      return `base lost: ${f.reason.replaceAll('_', ' ')}`;
    case 'resumed':
      return `continues after seq ${f.from}`;
    case 'idle':
      return 'no change for a while';
    case 'goaway':
      return `gateway restarting, reconnect after ${f.reconnect_after_ms} ms`;
    case 'error':
      return `${f.code}: ${f.message}`;
    case 'pong':
      return 'round trip';
    default:
      return '';
  }
}
