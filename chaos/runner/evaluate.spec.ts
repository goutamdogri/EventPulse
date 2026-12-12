import type { Experiment } from './experiment.ts';
import { AbortTracker, budgetConsumed, checkOk, mttd, mttr, type Sample, verdict } from './evaluate.ts';

const checks = [{ name: 'avail', promql: 'x', min: 2 }];
/** a sample every 5 s from t=0; values per sample */
const series = (vals: (number | null)[], abort: (boolean | null)[][] = []): Sample[] => vals.map((v, i) => ({ t: i * 5000, steady: { avail: v }, abort: abort[i] ?? [] }));
const exp = (over: Partial<Experiment['expect']> = {}): Experiment => ({
  id: 'self-test-x',
  title: 't',
  status: 'ready',
  hypothesis: 'a hypothesis long enough to pass',
  steady_state: checks,
  blast_radius: { namespaces: ['ep-chaos-test'] },
  inject: [],
  abort: [],
  expect: { alerts: ['ChaosTargetDegraded'], recover_within: '120s', audit: 'none', ...over },
});

describe('steady state and abort conditions (step 10.2)', () => {
  it('checks: max, min, missing', () => {
    expect(checkOk({ name: 'a', promql: '', max: 1 }, 1)).toBe(true);
    expect(checkOk({ name: 'a', promql: '', max: 1 }, 1.01)).toBe(false);
    expect(checkOk({ name: 'a', promql: '', min: 2 }, 1)).toBe(false);
    expect(checkOk({ name: 'a', promql: '', max: 1 }, null)).toBe(true);
    expect(checkOk({ name: 'a', promql: '', max: 1, missing: 'fail' }, null)).toBe(false);
  });
  it('an abort condition trips only after holding for its `for`; false resets it, unknown keeps it', () => {
    const t = new AbortTracker([{ for: '15s' }, {}]);
    const s = (i: number, a: (boolean | null)[]): Sample => ({ t: i * 5000, steady: {}, abort: a });
    expect(t.update(s(0, [true, false]))).toBe(-1);
    expect(t.update(s(1, [true, false]))).toBe(-1);
    expect(t.update(s(2, [false, false]))).toBe(-1); // reset
    expect(t.update(s(3, [true, false]))).toBe(-1);
    expect(t.update(s(4, [null, false]))).toBe(-1); // unknown: neither resets nor trips
    expect(t.update(s(5, [true, false]))).toBe(-1); // 10 s
    expect(t.update(s(6, [true, false]))).toBe(0); // 15 s
    expect(new AbortTracker([{}]).update(s(0, [true]))).toBe(0); // no `for`: at once
  });
});

describe('MTTD and MTTR (step 10.2)', () => {
  it('MTTD: the first expected alert after the injection; any page when none is expected', () => {
    const alerts = [
      { name: 'Old', severity: 'page', startsAt: 1000 },
      { name: 'ChaosTargetDegraded', severity: 'none', startsAt: 47_000 },
      { name: 'ErrorBudgetFastBurn', severity: 'page', startsAt: 80_000 },
    ];
    expect(mttd(20_000, alerts, ['ChaosTargetDegraded'])).toEqual({ s: 27, by: 'ChaosTargetDegraded' });
    expect(mttd(20_000, alerts, [])).toEqual({ s: 60, by: 'ErrorBudgetFastBurn' });
    expect(mttd(90_000, alerts, [])).toEqual({ s: null, by: null });
  });
  it('MTTR: the first sample after the last violation, once the window is covered', () => {
    // inject at 20 s; broken 25..60 s; steady from 65 s on
    const s = series([2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2]);
    expect(mttr(s, checks, 20_000, 30)).toEqual({ s: 45, impact: true, recoveredAt: 65_000 });
    expect(mttr(s, checks, 20_000, 60)).toEqual({ s: null, impact: true, recoveredAt: null }); // only 35 s steady after
    expect(mttr(series([2, 2, 2, 2, 2]), checks, 5000, 10)).toEqual({ s: 0, impact: false, recoveredAt: 5000 });
    expect(mttr(series([2, 1, 1]), checks, 0, 10)).toEqual({ s: null, impact: true, recoveredAt: null });
  });
  it('error budget consumed: 1 % errors for one hour of a 99.9 % / 30 d SLO = 1/72 of the budget', () => {
    expect(budgetConsumed(0.01, 3600, 0.999, 30 * 86400)).toBeCloseTo(1 / 72, 6);
    expect(budgetConsumed(null, 3600, 0.999, 30 * 86400)).toBeNull();
    expect(budgetConsumed(-0.1, 3600, 0.999, 30 * 86400)).toBe(0);
  });
});

describe('verdict', () => {
  const alerts = [{ name: 'ChaosTargetDegraded', severity: 'none', startsAt: 30_000 }];
  it('confirmed', () => {
    expect(verdict(exp(), { aborted: null, mttdS: 10, mttrS: 60, alerts, injectAt: 20_000, audit: null })).toEqual({ result: 'confirmed', as_expected: true, reasons: [] });
  });
  it('aborted, expected or not', () => {
    expect(verdict(exp({ aborts: true }), { aborted: 'x held', mttdS: null, mttrS: null, alerts, injectAt: 0, audit: null })).toEqual({ result: 'aborted', as_expected: true, reasons: ['aborted: x held'] });
    expect(verdict(exp(), { aborted: 'x held', mttdS: null, mttrS: null, alerts, injectAt: 0, audit: null }).as_expected).toBe(false);
  });
  it('refuted: no alert, slow recovery, an unexpected page, loss', () => {
    const v = verdict(exp({ alerts: [], audit: 'reconciles' }), {
      aborted: null,
      mttdS: null,
      mttrS: 200,
      alerts: [{ name: 'ErrorBudgetFastBurn', severity: 'page', startsAt: 40_000 }],
      injectAt: 20_000,
      audit: { accepted: 100, stored: 98, lost: 2, duplicates: 0, drained: false },
    });
    expect(v.result).toBe('refuted');
    expect(v.reasons).toEqual(['page ErrorBudgetFastBurn fired; the hypothesis expects no page', 'recovered in 200 s, expected within 120 s', 'the audit never drained', '2 acknowledged event(s) lost']);
    expect(verdict(exp(), { aborted: null, mttdS: null, mttrS: null, alerts: [], injectAt: 0, audit: null }).reasons).toEqual(['expected alert ChaosTargetDegraded did not fire', 'steady state did not hold again while recording']);
  });
});
