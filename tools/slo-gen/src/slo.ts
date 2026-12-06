// slo-gen (Stage 7 step 4a, S7-F9): deploy/observability/slo.yaml -> recording rules, multi-window burn-rate alerts
// and error-budget rules (deploy/observability/rules/slo.generated.yml), and the SLO tables of docs/slo.md. Pure:
// every function here maps data to data; the CLI does the I/O. Output is deterministic (sorted, no timestamps), so CI
// can compare the committed file with a fresh render.
import { parse, stringify } from 'yaml';

export interface PolicyRow {
  name: string;
  severity: 'page' | 'ticket';
  factor: number;
  long: string;
  short: string;
  for: string;
}

export interface Sli {
  good: string;
  total: string;
  /** optional second counter added to the total (e.g. probes that timed out: bad, and not in the histogram) */
  total_extra?: string;
}

export interface Slo {
  name: string;
  description: string;
  sli: Sli;
  target: number;
  window: string;
  min_events: number;
  runbook: string;
  owner: string;
  dashboard: string;
}

export interface SloFile {
  runbookBase: string;
  policy: PolicyRow[];
  slos: Slo[];
}

/** Recording windows (the plan's list, every policy window included, plus the budget window). */
export const RECORD_WINDOWS = ['5m', '30m', '1h', '2h', '6h', '1d', '3d'];

const UNIT_S: Record<string, number> = { s: 1, m: 60, h: 3600, d: 86_400 };

export function durationSeconds(d: string): number {
  const m = /^(\d+)([smhd])$/.exec(d);
  if (!m) throw new Error(`bad duration "${d}" (want <n>s|m|h|d)`);
  return Number(m[1]) * UNIT_S[m[2]];
}

/** The shortest exact Prometheus spelling of a number of seconds (90 -> 90s, 120 -> 2m, 86400 -> 1d). */
export function formatSeconds(s: number): string {
  if (!Number.isInteger(s) || s <= 0) throw new Error(`a window must be a positive whole number of seconds, got ${s}`);
  for (const [u, n] of [['d', 86_400], ['h', 3600], ['m', 60]] as const) if (s % n === 0) return `${s / n}${u}`;
  return `${s}s`;
}

/** The test profile divides every window by 60 (1h -> 1m, 5m -> 5s): a live check runs in minutes, not hours. */
export function scale(d: string, divisor: number): string {
  return divisor === 1 ? d : formatSeconds(durationSeconds(d) / divisor);
}

export function loadSloFile(text: string): SloFile {
  const raw = parse(text) as Record<string, any>;
  const errors: string[] = [];
  const defaults = raw.defaults ?? {};
  const policy: PolicyRow[] = (raw.policy ?? []).map((p: any, i: number) => {
    for (const k of ['name', 'severity', 'factor', 'long', 'short', 'for']) if (p[k] === undefined) errors.push(`policy[${i}]: ${k} missing`);
    if (!['page', 'ticket'].includes(p.severity)) errors.push(`policy[${i}]: severity must be page or ticket`);
    return { name: p.name, severity: p.severity, factor: Number(p.factor), long: p.long, short: p.short, for: p.for };
  });
  const seen = new Set<string>();
  const slos: Slo[] = (raw.slos ?? []).map((s: any, i: number) => {
    const where = `slos[${i}] ${s.name ?? ''}`;
    if (!/^[a-z][a-z0-9-]*$/.test(s.name ?? '')) errors.push(`${where}: name must be kebab-case`);
    if (seen.has(s.name)) errors.push(`${where}: duplicate name`);
    seen.add(s.name);
    if (!(s.target > 0 && s.target < 1)) errors.push(`${where}: target must be between 0 and 1 (exclusive)`);
    if (!s.sli?.good || !s.sli?.total) errors.push(`${where}: sli.good and sli.total are required`);
    if (!s.runbook) errors.push(`${where}: runbook missing`);
    if (!(Number(s.min_events) >= 0)) errors.push(`${where}: min_events must be >= 0`);
    return {
      name: s.name,
      description: String(s.description ?? '').trim(),
      sli: { good: s.sli?.good, total: s.sli?.total, ...(s.sli?.total_extra ? { total_extra: s.sli.total_extra } : {}) },
      target: Number(s.target),
      window: s.window ?? defaults.window ?? '30d',
      min_events: Number(s.min_events ?? 0),
      runbook: s.runbook,
      owner: s.owner ?? defaults.owner ?? 'unowned',
      dashboard: s.dashboard ?? defaults.dashboard ?? '',
    };
  });
  for (const p of policy) for (const d of [p.long, p.short, p.for]) {
    try { durationSeconds(d); } catch (e) { errors.push(`policy ${p.name}: ${(e as Error).message}`); }
  }
  if (slos.length === 0) errors.push('no slos');
  if (errors.length) throw new Error(`slo.yaml:\n  ${errors.join('\n  ')}`);
  return { runbookBase: String(defaults.runbook_base ?? ''), policy, slos };
}

const errorBudget = (s: Slo) => +(1 - s.target).toPrecision(6);

function total(s: Slo, w: string): string {
  const base = `sum(rate(${s.sli.total}[${w}]))`;
  return s.sli.total_extra ? `${base} + (sum(rate(${s.sli.total_extra}[${w}])) or vector(0))` : base;
}

export interface Rule {
  record?: string;
  alert?: string;
  expr: string;
  for?: string;
  labels?: Record<string, string>;
  annotations?: Record<string, string>;
}

export interface RuleGroup {
  name: string;
  rules: Rule[];
}

export interface GenerateOptions {
  /** 1 = production windows; 60 = the test profile */
  divisor?: number;
}

/**
 * The test profile records under its own prefix and labels its alerts profile="test", so it can be loaded next to the
 * production rules (a live check) without two groups writing the same series.
 */
const prefixOf = (div: number) => (div === 1 ? 'slo' : 'slo_test');

/** Recording rules, error budget and burn-rate alerts for every SLO. */
export function generateRules(f: SloFile, o: GenerateOptions = {}): RuleGroup[] {
  const div = o.divisor ?? 1;
  const P = prefixOf(div);
  const windows = [...new Set([...RECORD_WINDOWS, ...f.policy.flatMap((p) => [p.long, p.short])])].sort((a, b) => durationSeconds(a) - durationSeconds(b));
  const groups: RuleGroup[] = [];
  for (const s of f.slos) {
    const rules: Rule[] = [];
    const lbl = { slo: s.name };
    for (const w of [...windows, s.window]) {
      const sw = scale(w, div);
      // the name keeps the production window (dashboards and alerts refer to it); the expression uses the profile's
      rules.push({ record: `${P}:sli_total:rate${w}`, expr: total(s, sw), labels: lbl });
      rules.push({ record: `${P}:sli_error:ratio_rate${w}`, expr: `1 - ((sum(rate(${s.sli.good}[${sw}])) or vector(0)) / (${total(s, sw)}))`, labels: lbl });
    }
    rules.push({ record: `${P}:error_budget_remaining:ratio`, expr: `1 - (${P}:sli_error:ratio_rate${s.window}{slo="${s.name}"} / ${errorBudget(s)})`, labels: lbl });
    rules.push({ record: `${P}:objective:ratio`, expr: String(s.target), labels: lbl });
    groups.push({ name: `${P.replace('_', '-')}-${s.name}-sli`, rules: dedupe(rules) });
  }
  const alerts: Rule[] = [];
  for (const s of f.slos) {
    for (const p of f.policy) {
      const threshold = +(p.factor * errorBudget(s)).toPrecision(6);
      const sel = `{slo="${s.name}"}`;
      const minRate = +(s.min_events / (durationSeconds(scale(p.long, div)))).toPrecision(6);
      alerts.push({
        alert: p.name,
        expr: [
          `${P}:sli_error:ratio_rate${p.long}${sel} > ${threshold}`,
          `${P}:sli_error:ratio_rate${p.short}${sel} > ${threshold}`,
          // low-traffic guard: at least min_events valid events in the long window
          `${P}:sli_total:rate${p.long}${sel} >= ${minRate}`,
        ].join('\nand\n'),
        for: scale(p.for, div),
        labels: { severity: p.severity, slo: s.name, window: `${p.long}/${p.short}`, ...(div === 1 ? {} : { profile: 'test' }) },
        annotations: {
          summary: `${s.name}: error budget burning at ${p.factor}x or more (over ${p.long} and ${p.short})`,
          description: `${s.description} Errors over ${p.long}: {{ $value | humanizePercentage }} against a budget of ${pct(errorBudget(s))} (target ${pct(s.target)} over ${s.window}); ${p.factor}x burns ${budgetShare(p, s)} of the ${s.window} budget in ${p.long}.`,
          runbook_url: `${f.runbookBase}${s.runbook}`,
          dashboard_url: s.dashboard,
        },
      });
    }
  }
  groups.push({ name: div === 1 ? 'slo-burn-rate-alerts' : 'slo-test-burn-rate-alerts', rules: alerts });
  return groups;
}

function dedupe(rules: Rule[]): Rule[] {
  const seen = new Set<string>();
  return rules.filter((r) => {
    const k = `${r.record}|${JSON.stringify(r.labels)}`;
    if (seen.has(k)) return false;
    seen.add(k);
    return true;
  });
}

const pct = (x: number) => `${+(x * 100).toPrecision(4)}%`;
const budgetShare = (p: PolicyRow, s: Slo) => pct((p.factor * durationSeconds(p.long)) / durationSeconds(s.window));

export function renderRules(groups: RuleGroup[], header: string): string {
  return `${header}\n${stringify({ groups }, { lineWidth: 0, indent: 2 })}`;
}

export const RULES_HEADER = [
  '# GENERATED by tools/slo-gen from deploy/observability/slo.yaml (make slo-gen). Do not edit: change slo.yaml.',
  '# slo:sli_total:rate<w> and slo:sli_error:ratio_rate<w> per SLO and window; slo:error_budget_remaining:ratio;',
  '# multi-window burn-rate alerts (page: 14.4x 1h/5m, 6x 6h/30m; ticket: 1x 3d/6h) with a low-traffic guard.',
].join('\n');

/** Allowed error time over the window at 100% failure, readable (99.9% over 30 d -> 43 min). */
export function budgetTime(s: Slo): string {
  const min = (errorBudget(s) * durationSeconds(s.window)) / 60;
  return min >= 120 ? `${+(min / 60).toFixed(1)} h` : `${Math.round(min)} min`;
}

export function sloTable(f: SloFile): string {
  const rows = f.slos.map((s) => `| \`${s.name}\` | ${pct(s.target)} | ${s.window} | ${budgetTime(s)} | \`${s.sli.good}\` | \`${s.sli.total}\`${s.sli.total_extra ? ` + \`${s.sli.total_extra}\`` : ''} | ${s.min_events} | [runbook](${s.runbook.replace(/^docs\//, '')}) |`);
  return ['| SLO | Target | Window | Budget (all failing) | Good | Valid (total) | Min. events to page | Runbook |', '| --- | --- | --- | --- | --- | --- | --- | --- |', ...rows].join('\n');
}

export function alertTable(f: SloFile): string {
  const rows = f.slos.flatMap((s) => f.policy.map((p) => `| \`${p.name}\` | \`${s.name}\` | ${p.severity} | > ${p.factor}x budget (${+(p.factor * errorBudget(s) * 100).toPrecision(4)}% errors) over ${p.long} and ${p.short}, for ${p.for} | ${budgetShare(p, s)} |`));
  return ['| Alert | SLO | Severity | Condition | Budget burned when it fires |', '| --- | --- | --- | --- | --- |', ...rows].join('\n');
}

/** Replace the text between <!-- GENERATED:<id> --> and <!-- /GENERATED:<id> --> (both kept). */
export function splice(doc: string, id: string, body: string): string {
  const open = `<!-- GENERATED:${id} -->`;
  const close = `<!-- /GENERATED:${id} -->`;
  const a = doc.indexOf(open);
  const b = doc.indexOf(close);
  if (a < 0 || b < a) throw new Error(`markers ${open} ... ${close} not found`);
  return `${doc.slice(0, a + open.length)}\n${body}\n${doc.slice(b)}`;
}
