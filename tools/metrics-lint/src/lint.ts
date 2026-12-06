// The cardinality guard (Stage 7 step 2a, S7-F8): pure, unit-tested. Parses a Prometheus text exposition and checks
//   1. a forbidden label (tenant, endpoint, event_id, url, path, ...) appears only on an allow-listed metric, and with
//      at most the profile's number of distinct values (local: the Stage 5/6 caps; cloud: 1, top-N gauges 20)
//   2. the scrape has at most seriesBudget series (default 2000 per service)

export type Profile = 'local' | 'cloud';

export interface AllowEntry {
  metric: string;
  label: string;
  local: number;
  cloud: number;
  why: string;
}

export interface Allowlist {
  forbidden: string[];
  seriesBudget: number;
  allow: AllowEntry[];
}

export interface Sample {
  family: string;
  labels: Record<string, string>;
}

const SUFFIXES = ['_bucket', '_sum', '_count', '_created', '_total_created'];

/** The metric family of a sample name (histogram / summary suffixes stripped when the family has a TYPE line). */
export function parseExposition(text: string): Sample[] {
  const families = new Set<string>();
  for (const line of text.split('\n')) {
    const m = /^# TYPE ([a-zA-Z_:][a-zA-Z0-9_:]*) /.exec(line);
    if (m) families.add(m[1]);
  }
  const out: Sample[] = [];
  for (const raw of text.split('\n')) {
    // OpenMetrics: a sample may end with an exemplar (` # {trace_id="..."} value ts`); it is not part of the series
    const line = raw.trim().split(' # ')[0];
    if (!line || line.startsWith('#')) continue;
    const m = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+\S+/.exec(line);
    if (!m) continue;
    let family = m[1];
    if (!families.has(family)) {
      const suffix = SUFFIXES.find((s) => family.endsWith(s) && families.has(family.slice(0, -s.length)));
      if (suffix) family = family.slice(0, -suffix.length);
    }
    const labels: Record<string, string> = {};
    const body = m[3] ?? '';
    for (const lm of body.matchAll(/([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"/g)) labels[lm[1]] = lm[2];
    out.push({ family, labels });
  }
  return out;
}

export interface Violation {
  kind: 'forbidden_label' | 'over_cap' | 'over_budget';
  metric?: string;
  label?: string;
  detail: string;
}

export interface LintResult {
  series: number;
  violations: Violation[];
  /** allow-listed labels seen, with their distinct value counts (for the report) */
  allowed: Array<{ metric: string; label: string; values: number; cap: number }>;
}

export function lint(text: string, allowlist: Allowlist, profile: Profile): LintResult {
  const samples = parseExposition(text);
  const violations: Violation[] = [];
  const values = new Map<string, Set<string>>(); // `${family}|${label}` -> distinct values
  for (const s of samples) {
    for (const label of allowlist.forbidden) {
      if (!(label in s.labels)) continue;
      const k = `${s.family}|${label}`;
      const set = values.get(k) ?? new Set<string>();
      set.add(s.labels[label]);
      values.set(k, set);
    }
  }
  const allowed: LintResult['allowed'] = [];
  for (const [k, set] of values) {
    const [metric, label] = k.split('|');
    const entry = allowlist.allow.find((a) => a.metric === metric && a.label === label);
    if (!entry) {
      violations.push({ kind: 'forbidden_label', metric, label, detail: `${metric} has the forbidden label "${label}" (${set.size} value(s)) and is not on the allow-list` });
      continue;
    }
    const cap = profile === 'cloud' ? entry.cloud : entry.local;
    allowed.push({ metric, label, values: set.size, cap });
    if (set.size > cap) violations.push({ kind: 'over_cap', metric, label, detail: `${metric}{${label}} has ${set.size} distinct values, more than its ${profile} cap ${cap} (${entry.why})` });
  }
  if (samples.length > allowlist.seriesBudget) violations.push({ kind: 'over_budget', detail: `${samples.length} series, more than the budget of ${allowlist.seriesBudget}` });
  return { series: samples.length, violations, allowed };
}
