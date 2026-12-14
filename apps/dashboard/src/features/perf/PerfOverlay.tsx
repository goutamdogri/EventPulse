import { useEffect, useState } from 'react';
import { cx } from '../../components/ui';
import type { PerfMonitor, PerfSnapshot } from './perfMonitor';

// `?perf=1`: the counters, once a second, in a corner. Plain text on a sheet: it must not cost what it measures (one
// small render a second). The same numbers are window.__ep_perf.

const v = (x: number | null | undefined, unit = '') => (x === null || x === undefined ? 'n/a' : `${x}${unit}`);

/** budget marks: the requirement's thresholds (docs/perf-budget.md) */
const fpsOk = (s: PerfSnapshot) => s.fps.p50 === null || s.fps.p50 >= 55;
const ageOk = (s: PerfSnapshot) => s.dataAgeS === null || s.dataAgeS <= 5;

export function PerfOverlay({ monitor }: { monitor: PerfMonitor }) {
  const [s, setS] = useState<PerfSnapshot>(() => monitor.snapshot());
  const [open, setOpen] = useState(true);
  useEffect(() => {
    const id = setInterval(() => setS(monitor.snapshot()), 1_000);
    return () => clearInterval(id);
  }, [monitor]);

  const top = Object.entries(s.redux.byType)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 3);
  const rows: [string, string, boolean?][] = [
    ['Frame rate', `${v(s.fps.p50)} fps p50, ${v(s.fps.p5)} p5`, fpsOk(s)],
    ['Slow frames', `${v(s.fps.slowFramesPerS)} /s over 20 ms`],
    [
      'Long tasks',
      monitor.observesLongTasks
        ? `${s.longTasks.inWindow} (${s.longTasks.inWindowMs} ms) in ${s.windowS} s, ${s.longTasks.total} in all`
        : 'n/a in this browser',
    ],
    ['JS heap', s.heap.usedMB === null ? 'n/a (Chromium only)' : `${s.heap.usedMB} MB`],
    ['React commits', `${s.commits.perS} /s, ${v(s.commits.p50Ms, ' ms')} p50, ${v(s.commits.p95Ms, ' ms')} p95`],
    ['Dispatches', `${s.redux.dispatchesPerS} /s`],
    ['Flush cost', `${v(s.redux.flushP50Ms, ' ms')} p50, ${v(s.redux.flushP95Ms, ' ms')} p95`],
    ['Update to paint', `${v(s.latency.p50Ms, ' ms')} p50, ${v(s.latency.p95Ms, ' ms')} p95`],
    ['Data age', v(s.dataAgeS, ' s'), ageOk(s)],
  ];

  return (
    <aside
      aria-label="Performance"
      data-testid="perf-overlay"
      className="fixed right-3 bottom-3 z-50 w-[22rem] rounded-field border border-grid-strong bg-sheet/95 text-xs text-ink shadow-[0_2px_0_rgba(20,38,43,0.08)] backdrop-blur-sm"
    >
      <button
        type="button"
        onClick={() => setOpen((o) => !o)}
        aria-expanded={open}
        className="flex w-full cursor-pointer items-baseline justify-between px-3 py-2 text-left font-medium"
      >
        Performance, last {s.windowS} s<span className="font-normal text-graphite">{open ? 'Hide' : 'Show'}</span>
      </button>
      {open && (
        <dl className="grid grid-cols-[7.5rem_1fr] gap-x-3 gap-y-1 border-t border-grid px-3 py-2 tabular-nums">
          {rows.map(([k, val, ok]) => (
            <div key={k} className="contents">
              <dt className="text-graphite">{k}</dt>
              <dd className={cx(ok === false && 'font-medium text-alarm')} data-figure={k}>
                {val}
              </dd>
            </div>
          ))}
          {top.length > 0 && (
            <>
              <dt className="text-graphite">Busiest actions</dt>
              <dd className="truncate">{top.map(([t, n]) => `${t.replace(/^realtime\//, '')} ${n}`).join(', ')}</dd>
            </>
          )}
        </dl>
      )}
    </aside>
  );
}

/** The dev modes are on: say so on every view, in the alarm colour (results from these modes are not the product's). */
export function DevModeBanner({ perMessage, uncapped }: { perMessage: boolean; uncapped: boolean }) {
  if (!perMessage && !uncapped) return null;
  const what = [
    perMessage && 'one store update per message (?render=per-message), not at most 10 a second',
    uncapped && 'series are never trimmed (?cap=0): memory grows without bound',
  ].filter(Boolean);
  return (
    <div
      role="alert"
      data-testid="dev-mode-banner"
      className="bg-alarm px-4 py-2 text-center text-sm font-medium text-sheet"
    >
      Experiment mode: {what.join('; ')}. Take it out of the address to measure the real dashboard.
    </div>
  );
}
