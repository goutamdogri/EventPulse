import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { alertsOf, checkRunbooks, runbookPath } from './inventory.ts';
import { RULES_HEADER, budgetTime, formatSeconds, generateRules, loadSloFile, renderRules, scale, splice } from './slo.ts';

const MINI = `
defaults: { window: 30d, owner: me, dashboard: /d/x, runbook_base: https://h/r/blob/main/ }
policy:
  - { name: FastBurn, severity: page, factor: 14.4, long: 1h, short: 5m, for: 1m }
  - { name: Ticket, severity: ticket, factor: 1, long: 3d, short: 6h, for: 30m }
slos:
  - name: api
    description: d
    sli: { good: 'g_total{code="202"}', total: 'g_total', total_extra: 'x_total' }
    target: 0.999
    min_events: 100
    runbook: docs/runbooks/api.md
`;

describe('slo-gen', () => {
  it('durations: parse, scale by the test profile, print the shortest exact form', () => {
    expect(scale('1h', 60)).toBe('1m');
    expect(scale('5m', 60)).toBe('5s');
    expect(scale('3d', 60)).toBe('72m');
    expect(scale('30d', 60)).toBe('12h');
    expect(formatSeconds(86_400)).toBe('1d');
    expect(() => formatSeconds(0.5)).toThrow();
  });

  it('validates slo.yaml and reports every problem at once', () => {
    expect(() => loadSloFile('policy: []\nslos:\n  - { name: Bad_Name, target: 1.5 }\n')).toThrow(/kebab-case[\s\S]*target[\s\S]*sli.good[\s\S]*runbook/);
  });

  it('recording rules per window: total rate (+ the extra counter) and the error ratio, empty good rate = 0', () => {
    const g = generateRules(loadSloFile(MINI));
    const rules = g[0].rules;
    const total5m = rules.find((r) => r.record === 'slo:sli_total:rate5m')!;
    expect(total5m.expr).toBe('sum(rate(g_total[5m])) + (sum(rate(x_total[5m])) or vector(0))');
    expect(rules.find((r) => r.record === 'slo:sli_error:ratio_rate1h')!.expr).toBe('1 - ((sum(rate(g_total{code="202"}[1h])) or vector(0)) / (sum(rate(g_total[1h])) + (sum(rate(x_total[1h])) or vector(0))))');
    expect(rules.filter((r) => r.record === 'slo:sli_error:ratio_rate30d')).toHaveLength(1); // the budget window, once
    expect(rules.find((r) => r.record === 'slo:error_budget_remaining:ratio')!.expr).toBe('1 - (slo:sli_error:ratio_rate30d{slo="api"} / 0.001)');
  });

  it('burn-rate alert: both windows above factor x budget, the low-traffic guard, runbook and severity labels', () => {
    const a = generateRules(loadSloFile(MINI)).at(-1)!.rules[0];
    expect(a.alert).toBe('FastBurn');
    expect(a.expr).toBe('slo:sli_error:ratio_rate1h{slo="api"} > 0.0144\nand\nslo:sli_error:ratio_rate5m{slo="api"} > 0.0144\nand\nslo:sli_total:rate1h{slo="api"} >= 0.0277778');
    expect(a.labels).toEqual({ severity: 'page', slo: 'api', window: '1h/5m' });
    expect(a.annotations!.runbook_url).toBe('https://h/r/blob/main/docs/runbooks/api.md');
    expect(a.annotations!.description).toContain('burns 2% of the 30d budget in 1h');
  });

  it('the test profile has its own names (slo_test:, profile=test) and divides every window, for and guard rate by 60', () => {
    const groups = generateRules(loadSloFile(MINI), { divisor: 60 });
    const r1h = groups[0].rules.find((r) => r.record === 'slo_test:sli_error:ratio_rate1h')!;
    expect(r1h.expr).toContain('[1m]');
    const a = groups.at(-1)!.rules[0];
    expect(a.for).toBe('1s');
    expect(a.expr).toContain('slo_test:sli_total:rate1h{slo="api"} >= 1.66667'); // 100 events per minute
    expect(a.labels).toMatchObject({ profile: 'test' });
    // its own names: it can be loaded next to the production rules
    expect(groups.flatMap((g) => g.rules).every((r) => !r.record || r.record.startsWith('slo_test:'))).toBe(true);
  });

  it('budget time: 99.9% over 30 d is 43 minutes', () => {
    expect(budgetTime(loadSloFile(MINI).slos[0])).toBe('43 min');
  });

  it('splices generated text between markers and refuses a document without them', () => {
    expect(splice('a\n<!-- GENERATED:t -->\nold\n<!-- /GENERATED:t -->\nb', 't', 'new')).toBe('a\n<!-- GENERATED:t -->\nnew\n<!-- /GENERATED:t -->\nb');
    expect(() => splice('nothing', 't', 'x')).toThrow(/markers/);
  });

  it('golden: the committed rules file is what slo.yaml generates', () => {
    const repo = resolve(import.meta.dirname, '../../..');
    const f = loadSloFile(readFileSync(resolve(repo, 'deploy/observability/slo.yaml'), 'utf8'));
    expect(readFileSync(resolve(repo, 'deploy/observability/rules/slo.generated.yml'), 'utf8')).toBe(renderRules(generateRules(f), RULES_HEADER));
  });
});

describe('alert inventory and runbook check', () => {
  const rules = `groups:
  - name: g
    rules:
      - alert: Paged
        expr: up == 0
        labels: { severity: page }
        annotations: { summary: s, runbook_url: 'https://x/blob/main/docs/runbooks/a.md#section' }
      - alert: NoRunbook
        expr: up == 0
        labels: { severity: page }
      - alert: Odd
        expr: up == 0
        labels: { severity: warning }
      - record: r
        expr: up
`;
  it('lists alerts with severity and runbook; recording rules are skipped', () => {
    expect(alertsOf('rules/x.yml', rules).map((a) => a.alert)).toEqual(['Paged', 'NoRunbook', 'Odd']);
    expect(runbookPath('https://x/blob/main/docs/runbooks/a.md#s')).toBe('docs/runbooks/a.md');
  });

  it('a page needs an existing runbook with every section; unknown severities are refused', () => {
    const full = ['Symptoms', 'Impact', 'Likely causes', 'Diagnosis steps', 'Mitigation', 'Escalation', 'Verification', 'Related'].map((h) => `## ${h}\n`).join('');
    const ok = checkRunbooks(alertsOf('x', rules), (p) => (p === 'docs/runbooks/a.md' ? full : null));
    expect(ok.map((p) => p.alert)).toEqual(['NoRunbook', 'Odd']);
    const missing = checkRunbooks(alertsOf('x', rules), (p) => (p === 'docs/runbooks/a.md' ? '## Symptoms\n' : null));
    expect(missing.filter((p) => p.alert === 'Paged').map((p) => p.problem)).toContain('docs/runbooks/a.md: section "## Impact" missing');
  });
});
