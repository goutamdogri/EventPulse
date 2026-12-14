import { useSyncExternalStore } from 'react';
import { MOCK_ACTIONS, MOCK_TOGGLES, type MockAction, type MockGateway, type MockToggle } from '../../realtime/mock';

// The mock gateway's fault buttons on #/debug (mock mode only; loaded lazily with the mock gateway).

const LABELS: Record<MockToggle | MockAction, string> = {
  stall: 'Stall the pipeline',
  lag: 'Pipeline lagging',
  unknown: 'Pipeline status unknown',
  idle: 'Stop the traffic',
  late: 'Delay the data',
  silent: 'Go silent',
  flood: 'Flood (10x traffic)',
  drop: 'Lose one update',
  kill: 'Restart the gateway',
  slow: 'Close as too slow',
};

export function MockFaults({ gw }: { gw: MockGateway }) {
  const version = useSyncExternalStore(
    (fn) => gw.onChange(fn),
    () => [...gw.toggles].join(',') + gw.boot,
  );
  return (
    <section
      aria-label="Mock gateway faults"
      className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
      data-version={version}
    >
      <p className="font-medium">Mock gateway</p>
      <p className="mt-1 text-sm text-graphite">Faults for trying the connection without a backend.</p>
      <div className="mt-4 flex flex-col gap-2">
        {MOCK_TOGGLES.map((t) => (
          <button
            key={t}
            type="button"
            aria-pressed={gw.toggles.has(t)}
            onClick={() => gw.setToggle(t, !gw.toggles.has(t))}
            className="flex cursor-pointer items-center justify-between rounded-field border border-grid-strong px-3 py-2 text-left text-sm hover:border-graphite aria-pressed:border-pen aria-pressed:bg-pen-soft"
          >
            {LABELS[t]}
            <span className="text-graphite">{gw.toggles.has(t) ? 'on' : 'off'}</span>
          </button>
        ))}
        {MOCK_ACTIONS.map((a) => (
          <button
            key={a}
            type="button"
            onClick={() => gw.trigger(a)}
            className="cursor-pointer rounded-field border border-grid-strong px-3 py-2 text-left text-sm hover:border-graphite"
          >
            {LABELS[a]}
          </button>
        ))}
      </div>
    </section>
  );
}
