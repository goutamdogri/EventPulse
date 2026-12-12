// The incident timeline (Stage 7 step 11.1): entries from every source, merged, sorted, cut to the window, as a
// Markdown table to paste into the postmortem. Pure; the sources (sources.ts) only produce entries.
import { fmt } from './time.ts';

export type Source = 'alert' | 'k8s' | 'helm' | 'deploy' | 'rollout' | 'chaos' | 'annotation' | 'note';
export type Phase = 'detection' | 'diagnosis' | 'mitigation' | 'resolution' | '';
export interface Entry {
  t: number;
  source: Source;
  what: string;
  detail?: string;
  /** a suggestion for the postmortem's phase column; the author decides */
  phase?: Phase;
}

const ORDER: Source[] = ['note', 'deploy', 'rollout', 'chaos', 'helm', 'k8s', 'alert', 'annotation'];

export function merge(lists: Entry[][], from: number, to: number): Entry[] {
  const seen = new Set<string>();
  const out: Entry[] = [];
  for (const e of lists.flat()) {
    if (e.t < from || e.t > to) continue;
    const k = `${e.t}|${e.source}|${e.what}`;
    if (seen.has(k)) continue;
    seen.add(k);
    out.push(e);
  }
  return out.sort((a, b) => a.t - b.t || ORDER.indexOf(a.source) - ORDER.indexOf(b.source) || a.what.localeCompare(b.what));
}

/**
 * Suggested phases: the first page firing is detection (any alert when no page fired); a rollback, an uncordon, a
 * revert or a scale back is mitigation; the last alert resolving is resolution. Explicit phases (notes) win.
 */
export function suggestPhases(entries: Entry[]): Entry[] {
  const out = entries.map((e) => ({ ...e }));
  const firing = out.filter((e) => e.source === 'alert' && e.what.endsWith('firing'));
  const first = firing.find((e) => e.detail?.includes('severity=page')) ?? firing[0];
  if (first && !first.phase) first.phase = 'detection';
  for (const e of out) if (!e.phase && /rollback|rolled back|uncordon|revert|scaled back|restored/i.test(`${e.what} ${e.detail ?? ''}`)) e.phase = 'mitigation';
  const resolved = out.filter((e) => e.source === 'alert' && e.what.endsWith('resolved'));
  const last = resolved[resolved.length - 1];
  if (last && !last.phase) last.phase = 'resolution';
  return out;
}

const cell = (s: string) => s.replace(/\|/g, '\\|').replace(/\s+/g, ' ').trim();
export function markdown(entries: Entry[], from: number, to: number): string {
  const L = [`Timeline ${fmt(from)} to ${fmt(to)} UTC (tools/incident timeline; ${entries.length} entries). Phases are suggestions: edit them.`, '', '| Time (UTC) | Phase | Source | What | Detail |', '| --- | --- | --- | --- | --- |'];
  for (const e of entries) L.push(`| ${fmt(e.t)} | ${e.phase ?? ''} | ${e.source} | ${cell(e.what)} | ${cell((e.detail ?? '').slice(0, 300))} |`);
  return `${L.join('\n')}\n`;
}
