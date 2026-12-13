import { readFileSync } from 'node:fs';
import { basename } from 'node:path';
import { parse } from 'yaml';
import { type Experiment, files, lengthS, seconds, validate } from './experiment.ts';

const base = (): Experiment => ({
  id: 'I1-test',
  prd: 'I1',
  title: 't',
  status: 'not-run',
  hypothesis: 'killing a pod loses nothing acknowledged at all',
  environments: ['local'],
  steady_state: [{ name: 'x', promql: 'up', min: 1 }],
  load: { rate: 10, duration: '5m' },
  blast_radius: { namespaces: ['ep-app'], max_pods: 1 },
  inject: [{ at: '1m', action: 'pod-kill', target: { ns: 'ep-app', selector: 'a=b' }, count: 1 }],
  abort: [],
  expect: { alerts: [], recover_within: '120s', audit: 'reconciles' },
});

describe('experiment files (step 10.1)', () => {
  it('every file in chaos/experiments is valid, and the catalog has I1 to I14', () => {
    const all = files();
    for (const f of all) expect({ f: basename(f), errs: validate(parse(readFileSync(f, 'utf8')), f) }).toEqual({ f: basename(f), errs: [] });
    const ids = all.map((f) => basename(f).split('-')[0]).filter((x) => /^I\d+$/.test(x));
    expect(new Set(ids)).toEqual(new Set(Array.from({ length: 14 }, (_, i) => `I${i + 1}`)));
    for (const f of all.filter((x) => basename(x).startsWith('I'))) expect((parse(readFileSync(f, 'utf8')) as Experiment).status).toBe('not-run');
  });
  it('durations', () => {
    expect([seconds('250ms'), seconds('90s'), seconds('2m'), seconds('1h')]).toEqual([0.25, 90, 120, 3600]);
    expect(lengthS(base())).toBe(300);
    expect(() => seconds('2 minutes')).toThrow();
  });
  it('a valid experiment passes', () => {
    expect(validate(base())).toEqual([]);
  });
  it('schema errors: a missing field, an unknown action, a bad id', () => {
    const { hypothesis: _h, ...noHyp } = base();
    expect(validate(noHyp).join()).toMatch(/hypothesis/);
    expect(validate({ ...base(), inject: [{ at: '1m', action: 'rm-rf' }] }).join()).toMatch(/allowed values|must be equal to one of/);
    expect(validate({ ...base(), id: 'I99-x' }).join()).toMatch(/pattern/);
  });
  it('semantic errors: timing, injector parameters, file name, prd prefix', () => {
    expect(validate({ ...base(), inject: [{ ...base().inject[0], at: '6m' }] })).toEqual(['inject[0] at 6m is not inside the run (300 s)']);
    expect(validate({ ...base(), inject: [{ ...base().inject[0], duration: '5m' }] })).toEqual(['inject[0] lasts past the end of the run']);
    expect(validate({ ...base(), inject: [{ at: '1m', action: 'net-delay', target: { ns: 'ep-app', selector: 'a=b' }, delay: '200 ms' }] })).toEqual(['inject[0] net-delay: delay: e.g. "200ms" is required']);
    expect(validate(base(), '/x/I1-other.yaml')).toEqual(['file name I1-other.yaml must be I1-test.yaml']);
    expect(validate({ ...base(), prd: 'I2' })).toEqual(['id I1-test must start with its prd I2-']);
    expect(validate({ ...base(), load: null })).toEqual(['a run needs load.duration or duration', 'inject[0] at 1m is not inside the run (0 s)']);
  });
  it('an injector that cannot run in the declared environments', () => {
    expect(validate({ ...base(), environments: ['cloud'], inject: [{ at: '1m', action: 'deploy-bad', mode: 'slow' }] })).toEqual(['inject[0] deploy-bad runs only in local']);
  });
});
