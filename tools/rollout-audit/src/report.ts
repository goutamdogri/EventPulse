// The record of every rollout-audit run (Stage 7 step 9.1): docs/generated/rolling-deploy.json (every run) and the
// generated part of docs/reports/stage-7-rolling-deploy.md (between markers: the hand-written text around it stays).
import type { Verdict } from './verdict.ts';

export type Action = 'restart' | 'upgrade' | 'delete-pod' | 'negative';

export interface RunRecord {
  id: string;
  at: string;
  env: string;
  component: string;
  action: Action;
  workloads: string[];
  version: string | null;
  rate: number;
  rollout_s: number;
  p99_ms: { before: number | null; during: number | null; after: number | null };
  rebalances: number | null;
  verdict: Verdict;
  /** a negative control is expected to FAIL: `expected` says whether it did what it should */
  expected: boolean;
  caveat: string;
}

export interface RollingDeployFile {
  generated_at: string;
  caveat: string;
  runs: RunRecord[];
}

export const CAVEAT_LOCAL = 'local k3d on one laptop: k6, the cluster and the data plane share one CPU; timings (rollout, p99) must be measured again in the cloud (Appendix A)';

export function addRun(file: RollingDeployFile | null, run: RunRecord): RollingDeployFile {
  return { generated_at: run.at, caveat: file?.caveat ?? run.caveat, runs: [...(file?.runs ?? []), run] };
}

/** Done-when targets of step 9.4: consecutive clean runs (the newest ones, per component). */
export const TARGETS: { component: string; actions: Action[]; consecutive: number }[] = [
  { component: 'ingest-api', actions: ['restart', 'upgrade'], consecutive: 5 },
  { component: 'consumers', actions: ['restart', 'upgrade'], consecutive: 3 },
  { component: 'all', actions: ['restart', 'upgrade'], consecutive: 3 },
];

/** The newest runs of a component (given actions), counted back until the first unclean one. */
export function streak(runs: RunRecord[], component: string, actions: Action[]): number {
  let n = 0;
  for (const r of [...runs].reverse()) {
    if (r.component !== component || !actions.includes(r.action)) continue;
    if (!r.verdict.clean) break;
    n++;
  }
  return n;
}

export function status(runs: RunRecord[]): { target: string; streak: number; needed: number; met: boolean }[] {
  const rows = TARGETS.map((t) => {
    const s = streak(runs, t.component, t.actions);
    return { target: `${t.component} (${t.actions.join(' / ')})`, streak: s, needed: t.consecutive, met: s >= t.consecutive };
  });
  const neg = [...runs].reverse().find((r) => r.action === 'negative');
  rows.push({ target: 'negative control fails', streak: neg && neg.expected ? 1 : 0, needed: 1, met: !!neg && neg.expected });
  // graceful shutdown in the cluster: a clean delete-pod run of the API and one of the consumers
  for (const c of ['ingest-api', 'consumers']) {
    const ok = runs.some((r) => r.action === 'delete-pod' && r.component === c && r.verdict.clean);
    rows.push({ target: `graceful shutdown (delete-pod) ${c}`, streak: ok ? 1 : 0, needed: 1, met: ok });
  }
  return rows;
}

const n = (x: number | null) => (x === null ? '?' : String(Math.round(x)));

export function markdown(file: RollingDeployFile): string {
  const out: string[] = [];
  out.push('### Done when (step 9.4)', '', '| Target | Now | Needed | |', '| --- | --- | --- | --- |');
  for (const s of status(file.runs)) out.push(`| ${s.target} | ${s.streak} | ${s.needed} | ${s.met ? 'met' : 'not yet'} |`);
  out.push('', `### Runs (newest first; ${file.runs.length} in docs/generated/rolling-deploy.json)`, '');
  out.push('| Run | When (UTC) | Env | Component | Action | Rate/s | Requests | Failed | 429 | Lost | Dup. (bound) | Rollout s | p99 ms before / during / after | Rebalances | Verdict |');
  out.push('| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |');
  for (const r of [...file.runs].reverse().slice(0, 40)) {
    const t = r.verdict.totals;
    const verdict = r.action === 'negative' ? (r.expected ? 'failed, as expected' : '**passed: the test cannot fail**') : r.verdict.clean ? 'clean' : `**${r.verdict.failures[0]}**`;
    out.push(
      `| ${r.id} | ${r.at.slice(0, 16).replace('T', ' ')} | ${r.env} | ${r.component} | ${r.action} | ${r.rate} | ${t.requests} | ${t.failed} | ${t.rate_limited} | ${t.lost} | ${t.duplicates} (${t.duplicate_bound}) | ${Math.round(r.rollout_s)} | ${n(r.p99_ms.before)} / ${n(r.p99_ms.during)} / ${n(r.p99_ms.after)} | ${r.rebalances ?? '?'} | ${verdict.replaceAll('|', '/')} |`,
    );
  }
  return out.join('\n');
}

export const BEGIN = '<!-- rollout-audit: generated, do not edit by hand -->';
export const END = '<!-- /rollout-audit -->';

/** Replace the generated block of the report (append one when the markers are missing). */
export function spliceReport(doc: string, generated: string): string {
  const block = `${BEGIN}\n${generated}\n${END}`;
  const a = doc.indexOf(BEGIN);
  const b = doc.indexOf(END);
  if (a >= 0 && b > a) return doc.slice(0, a) + block + doc.slice(b + END.length);
  return `${doc.trimEnd()}\n\n${block}\n`;
}
