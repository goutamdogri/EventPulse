# ADR 0038: uPlot (canvas) for the dashboard's live charts, Recharts kept behind `?chart=svg`

- **Status:** Accepted for Stage 9 (mock numbers; the throttled-CPU numbers are deferred, D-4.1).
- **Date:** 2026-12-14
- **Author:** Goutam Dogri
- **Stage:** 9, dashboard plan step 4 (S9-F7)
- **Affects:** `apps/dashboard` ([`UplotChart.tsx`](../../apps/dashboard/src/features/overview/UplotChart.tsx),
  [`RechartsChart.tsx`](../../apps/dashboard/src/features/overview/RechartsChart.tsx),
  [`chartModel.ts`](../../apps/dashboard/src/features/overview/chartModel.ts)), experiment U8

## Context

The Overview draws events per minute for the last hour: the 8 busiest types, "Other types" and "All types", each 60
one-minute windows plus the open minute. The store changes up to 10 times a second (one `realtime/framesFlushed` per
animation frame, plan step 2), and the clock ticks twice a second, so the x-axis moves even without data. Every one of
those changes redraws the chart. The dashboard is shown on laptops next to a running demo, often with CPU to spare for
nothing else.

The question is what a redraw costs on the main thread: a chart that takes a frame's budget (16 ms) every update makes
the whole page stutter, the tabs and the table included.

## Options

| | uPlot (canvas) | Recharts (SVG) |
| --- | --- | --- |
| Drawing | one `<canvas>`; `setData` redraws it imperatively | an SVG tree rendered by React (Recharts 3) |
| Per update | React commits only the container; uPlot draws | React re-renders the chart's component tree and the DOM diff is applied |
| DOM size | 2 canvases | 254 SVG elements for the two charts (11 lines) |
| Bundle (gzip) | 22 KB | 106 KB (loaded only with `?chart=svg`) |
| Custom drawing (gap shading, dashed open minute) | canvas hooks (`drawAxes`, `draw`) | `ReferenceArea` and a second dashed `Line` per series |
| Tooltip, accessibility | own HTML tooltip; legend and table in HTML | built-in tooltip; legend and table in HTML |
| Ergonomics | imperative, more code (axes, splits, hooks) | declarative JSX, quick to write |

Both are fed the same `ChartModel` from the same selectors (`selectThroughput`), so only the chart differs.

## Measurements (mock, no throttling)

Mock gateway in `flood` (10x traffic; frames stay at the gateway's `rate_hz`), the Overview in the browser pane of the
Claude desktop app, 1440 x 1000, a mid-range laptop, 10 s after a 5 s warm-up. Commit time from a React `Profiler`
around each chart, draw time from uPlot's hooks, long tasks from `PerformanceObserver('longtask')`.

| | uPlot | Recharts |
| --- | --- | --- |
| Main-thread time per store update (commit + draw) | **0.3 ms** (commit 0.1 ms, p95 0.2; draw 0.12 ms, p95 0.3) | **9.3 ms** (commit p95 25.8 ms) |
| Long tasks (> 50 ms) in 10 s | 0 | 32, 2.5 s in all, the longest 98 ms |
| JS heap over 10 s | 73 -> 66 MB (collected) | 60 -> 105 MB (garbage from each re-render) |
| Frame rate | 37-40 fps | 2 fps in one run |

**Frame rate is not evidence here.** The pane throttles animation frames whenever the Claude window is not in view
(the canvas run itself fell to 6 fps once). Main-thread time and long tasks do not depend on that, and they say the same
thing on every run: Recharts spends 30x the time per update, enough to block whole frames under a flood.

## Decision

- **uPlot is the dashboard's chart for live series** (Overview now; Alerts sparklines and the Demo view later).
- **Recharts stays behind `?chart=svg`**, lazily loaded, so experiment U8 can show the difference live and the build
  carries no cost for it.
- **The adapters share one model.** `chartModel.ts` defines what a chart draws (lines, aligned x, gap, open-minute
  tails, the y-axis top), so the "no flat line" rule, colours and labels are the same in both and cannot drift.
- Small inline charts (the table's sparklines, `LiveLine`) stay hand-written SVG: one path each, no library.

## Consequences

- Chart code is imperative inside one component (`UplotChart`): created once, fed with `setData` / `setScale`,
  destroyed on unmount, recreated only when the set of lines changes (a type enters or leaves the top).
- Canvas pixels are not in the DOM: tests read the chart through its HTML (legend, table) and through the model;
  jsdom gets a no-op canvas context (`src/test/setup.ts`). Screen readers get the legend and the table, which carry
  every value the chart shows.
- Canvas cannot read CSS variables: the chart's grid and axis inks are hex constants in `chartModel.ts`, kept equal to
  the `@theme` tokens.
- If an SVG chart is ever needed for print or export, `RechartsChart` already renders the same model.

## Deferred

- **D-4.1:** the same runs with Chromium CPU throttling at 4x, then 6x (step 7's overlay), in a visible window, for
  frame rate and input delay, which the pane could not give.
