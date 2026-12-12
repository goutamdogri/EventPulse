import { addRun, BEGIN, END, markdown, type RunRecord, spliceReport, status, streak } from './report.ts';
import type { Verdict } from './verdict.ts';

const verdict = (clean: boolean): Verdict => ({
  clean,
  failures: clean ? [] : ['2 failed request(s) (during 2): {"network_error":2}'],
  warnings: [],
  totals: { requests: 1000, accepted: clean ? 1000 : 998, failed: clean ? 0 : 2, rate_limited: 0, unknown: 0, lost: 0, extra: 0, duplicates: 0, duplicate_bound: 50 },
  error_codes: {},
});
let i = 0;
const run = (component: string, action: RunRecord['action'], clean: boolean, expected = clean): RunRecord => ({
  id: `r${++i}`,
  at: `2026-12-12T10:${String(i).padStart(2, '0')}:00Z`,
  env: 'local',
  component,
  action,
  workloads: [component],
  version: null,
  rate: 200,
  rollout_s: 40,
  p99_ms: { before: 12, during: 30, after: 11 },
  rebalances: 0,
  verdict: verdict(clean),
  expected,
  caveat: 'x',
});

describe('rolling-deploy report', () => {
  it('a streak counts the newest clean runs and stops at the first unclean one', () => {
    const runs = [run('ingest-api', 'restart', true), run('ingest-api', 'restart', false), run('ingest-api', 'upgrade', true), run('consumers', 'restart', false), run('ingest-api', 'restart', true)];
    expect(streak(runs, 'ingest-api', ['restart', 'upgrade'])).toBe(2);
    expect(streak(runs, 'consumers', ['restart'])).toBe(0);
  });

  it('done-when: 5 API runs, 3 consumer and 3 all-component runs, a failing negative control, both graceful shutdowns', () => {
    let f = null;
    for (let k = 0; k < 5; k++) f = addRun(f, run('ingest-api', 'restart', true));
    for (let k = 0; k < 3; k++) f = addRun(f, run('consumers', 'upgrade', true));
    for (let k = 0; k < 2; k++) f = addRun(f, run('all', 'restart', true));
    f = addRun(f, run('ingest-api', 'negative', false, true));
    f = addRun(f, run('ingest-api', 'delete-pod', true));
    const s = status(f!.runs);
    expect(s.map((x) => [x.target, x.met])).toEqual([
      ['ingest-api (restart / upgrade)', true],
      ['consumers (restart / upgrade)', true],
      ['all (restart / upgrade)', false],
      ['negative control fails', true],
      ['graceful shutdown (delete-pod) ingest-api', true],
      ['graceful shutdown (delete-pod) consumers', false],
    ]);
  });

  it('a negative control that passed is called out: the test could not fail', () => {
    const f = addRun(null, run('ingest-api', 'negative', true, false));
    expect(markdown(f)).toMatch(/\*\*passed: the test cannot fail\*\*/);
    expect(status(f.runs).find((x) => x.target === 'negative control fails')!.met).toBe(false);
  });

  it('the generated block is replaced in place; text around it stays', () => {
    const doc = `# Report\n\nintro\n\n${BEGIN}\nold\n${END}\n\n## Fixes\nhand-written\n`;
    const out = spliceReport(doc, 'new');
    expect(out).toBe(`# Report\n\nintro\n\n${BEGIN}\nnew\n${END}\n\n## Fixes\nhand-written\n`);
    expect(spliceReport('# Report\n', 'x')).toBe(`# Report\n\n${BEGIN}\nx\n${END}\n`);
  });
});
