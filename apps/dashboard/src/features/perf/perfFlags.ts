// What the URL asks of the perf tooling (dashboard plan step 7). Honoured only in development, mock and perf builds
// (`vite build --mode perf`); a production build compiles all of it away.
//   ?perf=1               the overlay, and window.__ep_perf for Playwright
//   ?render=per-message   one framesFlushed per frame: breaks the 10-per-second rule on purpose (U8, U1's "before")
//   ?cap=0                series arrays are never trimmed (U7's "before")

export const PERF_BUILD = import.meta.env.DEV || import.meta.env.MODE === 'perf' || import.meta.env.MODE === 'mock';

export interface PerfFlags {
  perf: boolean;
  perMessage: boolean;
  uncapped: boolean;
}

export function perfFlags(search: string, enabled = PERF_BUILD): PerfFlags {
  if (!enabled) return { perf: false, perMessage: false, uncapped: false };
  const q = new URLSearchParams(search);
  return {
    perf: q.get('perf') === '1',
    perMessage: q.get('render') === 'per-message',
    uncapped: q.get('cap') === '0',
  };
}
