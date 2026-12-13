// The alert inventory (docs/alerts.md, generated) and the runbook check (Stage 7 step 4b): every alert of every rule
// file, and for every page a runbook that exists and has the required sections. Pure: the CLI reads the files.
import { parse } from 'yaml';

export interface AlertInfo {
  alert: string;
  severity: string;
  file: string;
  group: string;
  slo?: string;
  summary: string;
  runbook?: string;
  for?: string;
}

/** page: wakes someone; ticket: next working day; info: dashboard only, routed nowhere; heartbeat: the Watchdog */
export const SEVERITIES = ['page', 'ticket', 'info', 'heartbeat'] as const;

/** Sections every runbook of a paging alert must have (plan 4b.3), as level-2 headings. */
export const RUNBOOK_SECTIONS = ['Symptoms', 'Impact', 'Likely causes', 'Diagnosis', 'Mitigation', 'Escalation', 'Verification', 'Related'];

export function alertsOf(file: string, text: string): AlertInfo[] {
  const doc = parse(text) as { groups?: Array<{ name: string; rules?: any[] }> };
  const out: AlertInfo[] = [];
  for (const g of doc.groups ?? []) {
    for (const r of g.rules ?? []) {
      if (!r.alert) continue;
      out.push({
        alert: r.alert,
        severity: r.labels?.severity ?? '(none)',
        file,
        group: g.name,
        ...(r.labels?.slo ? { slo: r.labels.slo } : {}),
        summary: String(r.annotations?.summary ?? '').replace(/\s+/g, ' ').trim(),
        ...(r.annotations?.runbook_url ? { runbook: r.annotations.runbook_url } : {}),
        ...(r.for ? { for: r.for } : {}),
      });
    }
  }
  return out;
}

/** The repo path of a runbook URL: the part from "docs/runbooks/" on (anchors dropped). */
export function runbookPath(url: string): string | null {
  const i = url.indexOf('docs/runbooks/');
  return i < 0 ? null : url.slice(i).replace(/#.*$/, '');
}

export interface RunbookProblem {
  alert: string;
  problem: string;
}

/**
 * Every alert has a known severity; every page has a runbook_url into docs/runbooks/ whose file exists and has every
 * required section. `read` returns a file's text or null when it does not exist.
 */
export function checkRunbooks(alerts: AlertInfo[], read: (path: string) => string | null): RunbookProblem[] {
  const problems: RunbookProblem[] = [];
  const checked = new Map<string, string[]>();
  for (const a of alerts) {
    if (!(SEVERITIES as readonly string[]).includes(a.severity)) problems.push({ alert: a.alert, problem: `severity "${a.severity}" is not one of ${SEVERITIES.join(', ')}` });
    if (a.severity !== 'page') continue;
    if (!a.runbook) { problems.push({ alert: a.alert, problem: 'a page without runbook_url' }); continue; }
    const path = runbookPath(a.runbook);
    if (!path) { problems.push({ alert: a.alert, problem: `runbook_url ${a.runbook} is not under docs/runbooks/` }); continue; }
    if (!checked.has(path)) {
      const text = read(path);
      if (text === null) checked.set(path, ['the file does not exist']);
      else {
        const headings = new Set([...text.matchAll(/^## (.+)$/gm)].map((m) => m[1].trim().toLowerCase()));
        checked.set(path, RUNBOOK_SECTIONS.filter((s) => ![...headings].some((h) => h.startsWith(s.toLowerCase()))).map((s) => `section "## ${s}" missing`));
      }
    }
    for (const p of checked.get(path)!) problems.push({ alert: a.alert, problem: `${path}: ${p}` });
  }
  return problems;
}

export function alertsTable(alerts: AlertInfo[]): string {
  const order = (s: string) => { const i = (SEVERITIES as readonly string[]).indexOf(s); return i < 0 ? 9 : i; };
  const rows = [...alerts]
    .sort((a, b) => order(a.severity) - order(b.severity) || a.file.localeCompare(b.file) || a.alert.localeCompare(b.alert) || (a.slo ?? '').localeCompare(b.slo ?? ''))
    .map((a) => {
      const rb = a.runbook ? runbookPath(a.runbook) : null;
      const link = rb ? `[${rb.replace('docs/runbooks/', '')}](${rb.replace(/^docs\//, '')})` : '';
      return `| ${a.severity} | \`${a.alert}\`${a.slo ? ` (${a.slo})` : ''} | ${a.file} | ${a.summary.replace(/\|/g, '\\|')} | ${link} |`;
    });
  return ['| Severity | Alert | Rule file | Summary | Runbook |', '| --- | --- | --- | --- | --- |', ...rows].join('\n');
}
