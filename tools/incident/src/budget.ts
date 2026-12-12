// `incident budget --slo <name> --from --to` (Stage 7 step 11.1): the error budget a window consumed, from the SLO's
// own good / total selectors (deploy/observability/slo.yaml, the source of the recording rules), so the number is
// the one the burn-rate alerts saw. Equivalent full unavailability: the bad events expressed as minutes during which
// every request failed.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parse } from 'yaml';
import { ROOT } from './sources.ts';

export interface Slo {
  name: string;
  good: string;
  total: string;
  target: number;
  windowS: number;
}
export function loadSlo(name: string, file = resolve(ROOT, 'deploy/observability/slo.yaml')): Slo {
  const doc = parse(readFileSync(file, 'utf8'));
  const s = doc.slos.find((x: any) => x.name === name);
  if (!s) throw new Error(`no SLO "${name}" in deploy/observability/slo.yaml (${doc.slos.map((x: any) => x.name).join(', ')})`);
  const w = String(s.window ?? doc.defaults.window);
  const m = /^(\d+)([dhm])$/.exec(w);
  if (!m) throw new Error(`bad SLO window ${w}`);
  return { name, good: s.sli.good, total: s.sli.total, target: s.target, windowS: Number(m[1]) * { d: 86400, h: 3600, m: 60 }[m[2] as 'd' | 'h' | 'm'] };
}
/** PromQL for the good and total events in the window ending at `to` (evaluated at `to`) */
export const windowQueries = (s: Slo, seconds: number) => ({
  good: `sum(increase(${s.good}[${Math.max(60, Math.round(seconds))}s]))`,
  total: `sum(increase(${s.total}[${Math.max(60, Math.round(seconds))}s]))`,
});

export interface Budget {
  slo: string;
  target: number;
  window_s: number;
  good: number;
  total: number;
  bad: number;
  error_ratio: number;
  /** share of the whole SLO-window budget (1 = all of it) */
  consumed: number;
  /** the bad events as minutes of full unavailability at the window's average traffic */
  full_outage_min: number;
  /** the budget's own size, in minutes of full unavailability over the SLO window */
  budget_min: number;
}
export function compute(s: Slo, good: number, total: number, seconds: number): Budget {
  const bad = Math.max(0, total - good);
  const ratio = total > 0 ? bad / total : 0;
  return {
    slo: s.name,
    target: s.target,
    window_s: seconds,
    good,
    total,
    bad,
    error_ratio: ratio,
    consumed: (ratio * seconds) / (s.windowS * (1 - s.target)),
    full_outage_min: (ratio * seconds) / 60,
    budget_min: (s.windowS * (1 - s.target)) / 60,
  };
}
export function budgetMarkdown(b: Budget): string {
  return [
    `| SLO | Window | Requests (valid) | Bad | Error ratio | Budget consumed | Equivalent full outage |`,
    '| --- | --- | --- | --- | --- | --- | --- |',
    `| ${b.slo} (${(b.target * 100).toFixed(2)} %) | ${Math.round(b.window_s / 60)} min | ${Math.round(b.total)} | ${Math.round(b.bad)} | ${(b.error_ratio * 100).toFixed(3)} % | ${(b.consumed * 100).toFixed(2)} % of the ${Math.round(b.budget_min)}-minute budget | ${b.full_outage_min.toFixed(1)} min |`,
  ].join('\n');
}
