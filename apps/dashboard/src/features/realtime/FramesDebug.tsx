import { Suspense, lazy, useEffect, useRef, useState } from 'react';
import type { ServerFrame } from '@eventpulse/realtime-protocol';
import { useAppDispatch } from '../../app/hooks';
import { RealtimeConnection, type ConnectionState } from '../../realtime/connection';
import { SseTransport } from '../../realtime/sse';
import { WsTransport } from '../../realtime/ws';
import type { SubscribeSpec, TransportFactory } from '../../realtime/transport';
import type { MockGateway } from '../../realtime/mock';
import { ticketFetcher } from './realtimeApi';
import { cx } from '../../components/ui';

// #/debug: the connection core's raw frames, for building and for the mock gateway's faults (dashboard plan step 1).
// It owns its own connection until step 2 moves the connection into the realtime middleware.

const KEEP = 150;

/** What the page subscribes to: one series, the alerts and the usage channel. */
const SUBS: SubscribeSpec[] = [
  { id: 'agg', channel: 'aggregates', metric: 'count', window: '1m', types: ['checkout.started', 'order.placed'] },
  { id: 'al', channel: 'alerts' },
  { id: 'us', channel: 'usage' },
];

// loaded only in mock mode: the mock gateway is not in a production bundle
// `MODE` is a build-time constant: outside mock mode the import is dead code and no chunk is emitted
const MockFaults =
  import.meta.env.MODE === 'mock'
    ? lazy(() => import('./MockFaults').then((m) => ({ default: m.MockFaults })))
    : () => null;

async function transportFactory(): Promise<{ factory: TransportFactory; mock?: MockGateway }> {
  if (import.meta.env.MODE === 'mock') {
    const gw = (await import('../../realtime/mock')).sharedMockGateway();
    return { factory: gw.transport, mock: gw };
  }
  const sse = new URLSearchParams(window.location.search).get('transport') === 'sse';
  return { factory: sse ? () => new SseTransport() : () => new WsTransport() };
}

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

export function FramesDebug() {
  const dispatch = useAppDispatch();
  const [state, setState] = useState<ConnectionState | null>(null);
  const [rows, setRows] = useState<Row[]>([]);
  const [resyncing, setResyncing] = useState<string[]>([]);
  const [offset, setOffset] = useState(0);
  const [mock, setMock] = useState<MockGateway | undefined>();
  const counter = useRef(0);

  useEffect(() => {
    let conn: RealtimeConnection | undefined;
    let cancelled = false;
    void transportFactory().then(({ factory, mock: gw }) => {
      if (cancelled) return;
      setMock(gw);
      conn = connect(factory);
    });
    return () => {
      cancelled = true;
      conn?.stop();
    };

    function connect(factory: TransportFactory): RealtimeConnection {
      const conn: RealtimeConnection = new RealtimeConnection({
        transport: factory,
        getTicket: ticketFetcher(dispatch),
        sink: {
          onState: (s) => setState({ ...s }),
          onFrame: (frame, at) => {
            const row = { n: ++counter.current, at, frame };
            setRows((r) => [row, ...r].slice(0, KEEP));
            setOffset(conn.clock.offset);
          },
          onResyncing: (sub, on) => setResyncing((r) => (on ? [...new Set([...r, sub])] : r.filter((x) => x !== sub))),
        },
      });
      for (const s of SUBS) conn.subscribe(s);
      conn.start();
      return conn;
    }
  }, [dispatch]);

  return (
    <div className="mt-6 grid gap-6 lg:grid-cols-[18rem_1fr]">
      <aside className="flex flex-col gap-6">
        <section aria-label="Connection state" className="rounded-sheet border border-grid-strong bg-sheet p-5">
          <p className="flex items-center gap-2 font-medium">
            <span
              aria-hidden="true"
              className={cx(
                'size-2 rounded-full',
                state?.phase === 'open' ? 'bg-live' : state?.phase === 'stopped' ? 'bg-alarm' : 'bg-stale',
              )}
            />
            {state ? PHASE_TEXT[state.phase] : 'Starting'}
          </p>
          {state?.phase === 'backoff' && state.retryInMs !== undefined && (
            <p className="mt-1 text-sm text-graphite">next try in {(state.retryInMs / 1000).toFixed(1)} s</p>
          )}
          {state?.phase === 'stopped' && state.stopReason && (
            <p className="mt-1 text-sm text-alarm">Stopped because {STOP_TEXT[state.stopReason]}.</p>
          )}
          <dl className="mt-4 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-sm">
            <dt className="text-graphite">Transport</dt>
            <dd>
              {state?.transport === 'sse'
                ? 'Server-Sent Events'
                : state?.transport === 'mock'
                  ? 'Mock gateway'
                  : 'WebSocket'}
            </dd>
            <dt className="text-graphite">Gateway</dt>
            <dd>{state?.instance ?? 'none yet'}</dd>
            <dt className="text-graphite">Failed tries</dt>
            <dd>{state?.attempt ?? 0}</dd>
            <dt className="text-graphite">Last close</dt>
            <dd>
              {state?.lastClose
                ? `${state.lastClose.code ?? 'no code'}, ${state.lastClose.action.replaceAll('_', ' ')}`
                : 'none'}
            </dd>
            <dt className="text-graphite">Clock offset</dt>
            <dd>{offset} ms</dd>
            <dt className="text-graphite">Resyncing</dt>
            <dd>{resyncing.length ? resyncing.join(', ') : 'none'}</dd>
          </dl>
        </section>
        {mock && (
          <Suspense>
            <MockFaults gw={mock} />
          </Suspense>
        )}
      </aside>

      <section aria-label="Frames received" className="min-w-0 overflow-x-auto rounded-sheet border border-grid-strong bg-sheet">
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
