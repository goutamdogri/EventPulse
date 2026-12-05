// The skew rules as the real Prometheus evaluates them, with test-sized windows.
//
// The recording rules use 5-minute rates and the alerts wait 10-15 minutes (`for`). A test cannot wait that long, so
// it takes the expressions from infra/compose/prometheus/rules/stage-6.yml as they are, inlines the recording rules
// they reference, shortens every range ([5m] -> [20s]) and asks Prometheus to evaluate the result now (instant query).
// "The alert fires" here means: its expression returns the series (the `for` is not waited out).
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

export const PROM = process.env.PROMETHEUS_URL ?? 'http://localhost:9090';
const RULES = resolve(import.meta.dirname, '../../../infra/compose/prometheus/rules/stage-6.yml');

export interface Rule {
  kind: 'record' | 'alert';
  name: string;
  expr: string;
}

/** Every rule of the file (name + expression). A small line parser: the file's layout is regular. */
export function loadRules(file = RULES): Map<string, Rule> {
  const lines = readFileSync(file, 'utf8').split('\n');
  const out = new Map<string, Rule>();
  for (let i = 0; i < lines.length; i++) {
    const m = /^\s*- (record|alert): (\S+)\s*$/.exec(lines[i]);
    if (!m) continue;
    let j = i + 1;
    while (j < lines.length && !/^\s*expr:/.test(lines[j])) j++;
    const e = /^(\s*)expr:\s*(.*)$/.exec(lines[j])!;
    let expr = e[2];
    if (expr === '|') {
      const parts: string[] = [];
      const indent = e[1].length;
      for (j++; j < lines.length && (lines[j].trim() === '' || lines[j].search(/\S/) > indent); j++) parts.push(lines[j].trim());
      expr = parts.join(' ');
    }
    out.set(m[2], { kind: m[1] as Rule['kind'], name: m[2], expr: expr.trim() });
  }
  return out;
}

/** A rule's expression with the recording rules it uses inlined and every range set to `window`. */
export function expand(rules: Map<string, Rule>, name: string, window: string): string {
  const inline = (expr: string, depth: number): string => {
    if (depth > 10) throw new Error(`recording rules nested too deep in ${name}`);
    return expr.replace(/ep:[a-z0-9_:]+/g, (ref) => {
      const r = rules.get(ref);
      return r?.kind === 'record' ? `(${inline(r.expr, depth + 1)})` : ref;
    });
  };
  const rule = rules.get(name);
  if (!rule) throw new Error(`no rule ${name} in stage-6.yml`);
  return inline(rule.expr, 0).replace(/\[\d+[smh]\]/g, `[${window}]`);
}

export interface Sample {
  labels: Record<string, string>;
  value: number;
}

export async function query(expr: string): Promise<Sample[]> {
  const r = await fetch(`${PROM}/api/v1/query`, { method: 'POST', body: new URLSearchParams({ query: expr }) });
  const j = (await r.json()) as { status: string; error?: string; data?: { result: { metric: Record<string, string>; value: [number, string] }[] } };
  if (j.status !== 'success') throw new Error(`Prometheus: ${j.error} in ${expr}`);
  return j.data!.result.map((x) => ({ labels: x.metric, value: Number(x.value[1]) }));
}

/** The env="test" samples of a rule evaluated now with `window` ranges, optionally narrowed by more labels. */
export async function evalRule(rules: Map<string, Rule>, name: string, window: string, match: Record<string, string> = {}): Promise<Sample[]> {
  const all = await query(expand(rules, name, window));
  return all.filter((s) => s.labels.env === 'test' && Object.entries(match).every(([k, v]) => s.labels[k] === v));
}

/** The eventpulse-test scrape job exists (prometheus-config.yml reloaded) and the target on `port` is up. */
export async function waitScraped(port: number, timeoutMs = 20_000): Promise<void> {
  const t0 = Date.now();
  let last = 'no target';
  while (Date.now() - t0 < timeoutMs) {
    const j = (await (await fetch(`${PROM}/api/v1/targets?scrapePool=eventpulse-test`)).json()) as { data: { activeTargets: { scrapeUrl: string; health: string }[] } };
    const t = j.data.activeTargets.find((x) => x.scrapeUrl.includes(`:${port}/`));
    if (!t) throw new Error(`Prometheus has no eventpulse-test target on :${port}: reload it (curl -X POST ${PROM}/-/reload) after updating infra/compose/prometheus-config.yml`);
    if (t.health === 'up') return;
    last = t.health;
    await new Promise((r) => setTimeout(r, 500));
  }
  throw new Error(`eventpulse-test target :${port} is ${last} after ${timeoutMs} ms (host.docker.internal reachable from the Prometheus container?)`);
}
