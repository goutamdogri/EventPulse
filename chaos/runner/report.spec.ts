import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { Experiment } from './experiment.ts';
import { parsePredictions, render, type RunResult } from './report.ts';

const GOLDEN = resolve(import.meta.dirname, '__golden__/chaos-report.md');
const e = (id: string, prd: string | undefined, fixes?: Experiment['fixes']): Experiment => ({
  id,
  prd,
  title: `title of ${id}`,
  status: 'not-run',
  hypothesis: 'Killing any single stateless pod causes no failed acknowledged requests | beyond a brief window.',
  steady_state: [{ name: 'x', promql: 'up', min: 1 }],
  blast_radius: { namespaces: ['ep-app'] },
  inject: [],
  abort: [],
  expect: { alerts: [], recover_within: '120s', audit: 'reconciles' },
  fixes,
});
const r = (experiment: string, started: string, over: Partial<RunResult>): RunResult => ({
  run: `${started.replace(/[-:]/g, '').slice(0, 15)}-${experiment}`,
  experiment,
  title: '',
  env: 'local',
  context: 'k3d-eventpulse',
  started_at: started,
  ended_at: started,
  hypothesis: '',
  verdict: { result: 'confirmed', as_expected: true, reasons: [] },
  inject_at: started,
  mttd_s: null,
  detected_by: null,
  mttr_s: 42,
  impact: true,
  budget: { 'ingest-availability': 0.0123 },
  audit: { accepted: 1000, stored: 1000, lost: 0, duplicates: 3, drained: true },
  human_action: [],
  notes: [],
  timeline: [],
  alerts: [],
  samples: [],
  series: {},
  k8s_events: [],
  reverts_ok: true,
  ...over,
});
const fixture = () => {
  const exps = [e('I1-pod-kill', 'I1', [{ what: 'preStop 8 s', commit: 'abc1234' }]), e('I2-node-drain', 'I2'), e('I3-net', 'I3'), e('self-test-abort', undefined)];
  const runs = [
    r('I1-pod-kill', '2026-12-20T10:00:00Z', { verdict: { result: 'refuted', as_expected: false, reasons: ['2 acknowledged event(s) lost'] }, audit: { accepted: 10, stored: 8, lost: 2, duplicates: 0, drained: true } }),
    r('I1-pod-kill', '2026-12-21T10:00:00Z', { mttd_s: 75, detected_by: 'ErrorBudgetFastBurn', mttr_s: 190 }),
    r('I2-node-drain', '2026-12-21T11:00:00Z', { verdict: { result: 'aborted', as_expected: false, reasons: ['aborted: ingest-errors-5pct held for 60s'] }, human_action: ['uncordoned by hand'], reverts_ok: false, audit: null, budget: {} }),
    r('self-test-abort', '2026-12-21T12:00:00Z', { verdict: { result: 'aborted', as_expected: true, reasons: ['aborted: target-down'] }, audit: null }),
  ];
  const preds = parsePredictions(
    ['| # | Experiment | What I expect to hurt most | MTTD | MTTR |', '| --- | --- | --- | --- | --- |', '| 1 | I1-pod-kill | a broker kill stalls ingest | 2 min | 5 min |', '| 2 | I3-net | | | |', '| 3 | I9-x | not an experiment | | |'].join('\n'),
    exps.map((x) => x.id),
  );
  return { exps, runs, preds };
};

describe('chaos report (step 10.4)', () => {
  it('parses only filled prediction rows of known experiments', () => {
    expect(fixture().preds).toEqual([{ rank: '1', experiment: 'I1-pod-kill', prediction: 'a broker kill stalls ingest', mttd: '2 min', mttr: '5 min' }]);
  });
  it('renders the golden file (UPDATE_GOLDEN=1 to rewrite it after an intended change)', () => {
    const { exps, runs, preds } = fixture();
    const out = render(exps, runs, preds);
    if (process.env.UPDATE_GOLDEN === '1' || !existsSync(GOLDEN)) writeFileSync(GOLDEN, out);
    expect(out).toBe(readFileSync(GOLDEN, 'utf8'));
  });
  it('the empty report says what to do first', () => {
    const out = render([e('I1-pod-kill', 'I1')], [], []);
    expect(out).toContain('| I1-pod-kill: title of I1-pod-kill |');
    expect(out).toContain('| not-run |');
    expect(out).toContain('fill in `chaos/predictions.md`');
    expect(out).toContain('No run recorded yet.');
  });
});
