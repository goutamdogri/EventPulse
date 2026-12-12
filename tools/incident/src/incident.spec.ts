import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { compute, loadSlo, windowQueries } from './budget.ts';
import { actionItems, check, setTracking, withChecklist } from './postmortem.ts';
import { alertEntries, chaosEntries, deployEntries, helmEntries, k8sEventEntries, noteEntries, rolloutEntries, terminationEntries } from './sources.ts';
import { dur, fmt, parseTime } from './time.ts';
import { markdown, merge, suggestPhases } from './timeline.ts';

const fx = (f: string) => readFileSync(resolve(import.meta.dirname, '../test/fixtures', f), 'utf8');
const T = (s: string) => Date.parse(s);

describe('times', () => {
  it('ISO, dates, now and relative', () => {
    const now = T('2025-12-14T12:00:00Z');
    expect(parseTime('2025-12-14T10:02:00Z', now)).toBe(T('2025-12-14T10:02:00Z'));
    expect(parseTime('2025-12-14', now)).toBe(T('2025-12-14T00:00:00Z'));
    expect(parseTime('now', now)).toBe(now);
    expect(parseTime('-90m', now)).toBe(T('2025-12-14T10:30:00Z'));
    expect(parseTime('-1d', now)).toBe(T('2025-12-13T12:00:00Z'));
    expect(() => parseTime('yesterday', now)).toThrow(/not a time/);
    expect(fmt(T('2025-12-14T10:02:07.123Z'))).toBe('2025-12-14 10:02:07');
    expect([dur(42_000), dur(200_000), dur(3_900_000)]).toEqual(['42 s', '3 min 20 s', '1 h 05 min']);
  });
});

describe('timeline sources (recorded shapes)', () => {
  it('alert history from ALERTS: firing, resolved, a gap splits an alert, one still firing at the end has no resolved', () => {
    const e = alertEntries(JSON.parse(fx('alerts-range.json')).data.result, 15, T('2025-12-14T10:05:45Z'));
    expect(e.map((x) => [new Date(x.t).toISOString(), x.what])).toEqual([
      ['2025-12-14T10:03:00.000Z', 'ErrorBudgetFastBurn firing'],
      ['2025-12-14T10:04:00.000Z', 'ErrorBudgetFastBurn resolved'],
      ['2025-12-14T10:02:00.000Z', 'CauseHighCpu firing'],
      ['2025-12-14T10:02:30.000Z', 'CauseHighCpu resolved'],
      ['2025-12-14T10:05:00.000Z', 'CauseHighCpu firing'],
    ]);
    expect(e[0].detail).toBe('severity=page slo=ingest-availability');
    expect(e[2].detail).toBe('severity=none namespace=ep-app pod=ingest-api-7d9-abc');
  });
  it('Kubernetes events: warnings and lifecycle reasons, not the noise; eventTime when lastTimestamp is null', () => {
    const e = k8sEventEntries(JSON.parse(fx('events.json')));
    expect(e.map((x) => x.what)).toEqual(['Killing Pod/ep-app/ingest-api-7d9-abc', 'Warning Unhealthy Pod/ep-app/ingest-api-7d9-abc (x4)', 'ScalingReplicaSet Deployment/ep-app/ingest-api']);
    expect(new Date(e[2].t).toISOString()).toBe('2025-12-14T10:02:00.123Z');
    expect(k8sEventEntries(JSON.parse(fx('events.json')), true)).toHaveLength(4);
  });
  it('container terminations outlive the events', () => {
    expect(terminationEntries(JSON.parse(fx('pods.json')))).toEqual([{ t: T('2025-12-14T10:04:30Z'), source: 'k8s', what: 'OOMKilled ep-app/processor-5c-q1 processor', detail: 'exit 137; restarts 2' }]);
  });
  it('Helm history: install / upgrade / rollback', () => {
    expect(helmEntries('ep-app', 'ingest-api', JSON.parse(fx('helm-history.json'))).map((x) => x.what)).toEqual(['upgrade ep-app/ingest-api r11 (superseded)', 'upgrade ep-app/ingest-api r12 (superseded)', 'rollback ep-app/ingest-api r13 (deployed)']);
  });
  it('a deploy record: start, detection, end with the rollback', () => {
    expect(deployEntries(JSON.parse(fx('deploy.json'))).map((x) => [new Date(x.t).toISOString(), x.what, x.detail])).toEqual([
      ['2025-12-14T10:01:50.000Z', 'deploy sha-bbbbbbbbbbbb to local started', 'previous sha-aaaaaaaaaaaa'],
      ['2025-12-14T10:03:50.000Z', 'deploy sha-bbbbbbbbbbbb: problem detected', 'bake: ingest p99'],
      ['2025-12-14T10:06:10.000Z', 'deploy sha-bbbbbbbbbbbb: rolled_back', 'bake: ingest p99 312 ms > 250 ms; rolled back in 41 s'],
    ]);
  });
  it('rollout-audit runs and chaos timelines', () => {
    expect(rolloutEntries({ runs: [{ at: '2025-12-14T10:10:00Z', component: 'ingest-api', action: 'restart', verdict: { clean: false, failures: ['37 failed requests'] } }] })[0]).toMatchObject({ what: 'rollout-audit ingest-api restart: NOT CLEAN', detail: '37 failed requests' });
    expect(chaosEntries({ experiment: 'I1-pod-kill', timeline: [{ t: 1, kind: 'inject', detail: 'x' }, { t: 2, kind: 'revert', detail: 'y' }] }).map((x) => x.phase)).toEqual([undefined, 'mitigation']);
  });
  it('working notes: times with or without a zone (UTC), an optional phase; code blocks are not notes', () => {
    const md = ['    - 2025-12-14T09:00Z example in a code block', '- 2025-12-14T10:02Z [detection] 37 failed requests', '- 2025-12-14 10:09 k6 log: all within 3 s of SIGTERM', '* 2025-12-14T11:09:30+01:00 [mitigation] preStop 12 s', '- not a note'].join('\n');
    expect(noteEntries(md).map((x) => [new Date(x.t).toISOString(), x.phase, x.what])).toEqual([
      ['2025-12-14T10:02:00.000Z', 'detection', '37 failed requests'],
      ['2025-12-14T10:09:00.000Z', undefined, 'k6 log: all within 3 s of SIGTERM'],
      ['2025-12-14T10:09:30.000Z', 'mitigation', 'preStop 12 s'],
    ]);
  });
});

describe('the merged timeline', () => {
  const all = () => {
    const alerts = alertEntries(JSON.parse(fx('alerts-range.json')).data.result, 15, T('2025-12-14T10:05:45Z'));
    const notes = noteEntries('- 2025-12-14T10:02Z [diagnosis] looking at k6');
    return [alerts, k8sEventEntries(JSON.parse(fx('events.json'))), helmEntries('ep-app', 'ingest-api', JSON.parse(fx('helm-history.json'))), deployEntries(JSON.parse(fx('deploy.json'))), notes];
  };
  it('in order, inside the window, without duplicates; same second: notes before deploys before alerts', () => {
    const lists = all();
    const m = merge([...lists, lists[0]], T('2025-12-14T10:00:00Z'), T('2025-12-14T10:05:00Z'));
    expect(m.map((x) => `${fmt(x.t).slice(11)} ${x.source} ${x.what}`)).toEqual([
      '10:01:50 deploy deploy sha-bbbbbbbbbbbb to local started',
      '10:02:00 note looking at k6',
      '10:02:00 helm upgrade ep-app/ingest-api r12 (superseded)',
      '10:02:00 alert CauseHighCpu firing',
      '10:02:00 k8s ScalingReplicaSet Deployment/ep-app/ingest-api',
      '10:02:05 k8s Killing Pod/ep-app/ingest-api-7d9-abc',
      '10:02:09 k8s Warning Unhealthy Pod/ep-app/ingest-api-7d9-abc (x4)',
      '10:02:30 alert CauseHighCpu resolved',
      '10:03:00 alert ErrorBudgetFastBurn firing',
      '10:03:50 deploy deploy sha-bbbbbbbbbbbb: problem detected',
      '10:04:00 alert ErrorBudgetFastBurn resolved',
      '10:05:00 alert CauseHighCpu firing',
    ]);
  });
  it('suggested phases: the first page is detection, a rollback is mitigation, the last resolved alert is resolution', () => {
    const m = suggestPhases(merge(all(), T('2025-12-14T10:00:00Z'), T('2025-12-14T10:07:00Z')));
    const phase = (w: string) => m.find((x) => x.what === w)?.phase;
    expect(phase('ErrorBudgetFastBurn firing')).toBe('detection');
    expect(phase('CauseHighCpu firing')).toBeUndefined();
    expect(phase('rollback ep-app/ingest-api r13 (deployed)')).toBe('mitigation');
    expect(phase('ErrorBudgetFastBurn resolved')).toBe('resolution');
    expect(phase('looking at k6')).toBe('diagnosis');
    const md = markdown(m, T('2025-12-14T10:00:00Z'), T('2025-12-14T10:07:00Z'));
    expect(md).toContain('| 2025-12-14 10:03:00 | detection | alert | ErrorBudgetFastBurn firing | severity=page slo=ingest-availability |');
  });
});

describe('error budget', () => {
  const slo = loadSlo('ingest-availability');
  it('reads the SLO from deploy/observability/slo.yaml', () => {
    expect(slo).toMatchObject({ target: 0.999, windowS: 30 * 86400 });
    expect(windowQueries(slo, 3600).good).toBe(`sum(increase(${slo.good}[3600s]))`);
    expect(() => loadSlo('nope')).toThrow(/no SLO/);
  });
  it('hand-computed: 0.1 % errors for 1 h = 1/720 of a 99.9 % / 30 d budget (43.2 min), 0.06 min of full outage', () => {
    const b = compute(slo, 719_280, 720_000, 3600);
    expect(b.bad).toBe(720);
    expect(b.error_ratio).toBeCloseTo(0.001, 12);
    expect(b.consumed).toBeCloseTo(1 / 720, 12);
    expect(b.budget_min).toBeCloseTo(43.2, 9);
    expect(b.full_outage_min).toBeCloseTo(0.06, 12);
  });
  it('a 14.4x burn for an hour burns 2 % (the fast-burn page); no traffic burns nothing', () => {
    expect(compute(slo, 1_000_000 - 14_400, 1_000_000, 3600).consumed).toBeCloseTo(0.02, 12);
    expect(compute(slo, 0, 0, 3600).consumed).toBe(0);
  });
});

describe('postmortem check and action items', () => {
  const today = '2026-01-15';
  it('passes a complete postmortem (item 1 verified after its due date, item 2 not due yet)', () => {
    expect(check(fx('postmortem-ok.md'), today)).toEqual([]);
  });
  it('fails a missing owner and an overdue item without verification', () => {
    expect(check(fx('postmortem-missing-owner.md'), today)).toEqual([
      'action 1 "preStop 8 -> 12 s": due 2025-12-20 has passed and it is not verified (Verified by: the commit, test or run that closes it)',
      'action 2 "alert on rollout errors": no owner',
    ]);
  });
  it('fails missing sections, bad dates, no action item', () => {
    const md = fx('postmortem-ok.md').replace('## Where we got lucky', '## Luck').replace('2099-01-31', '31/01/2099');
    expect(check(md, today)).toEqual(['missing section "Where we got lucky"', 'action 2 "alert on rollout errors": due date must be YYYY-MM-DD, got "31/01/2099"']);
    expect(check('# x\n## Action items\n\nnone\n', today)).toContain('no action item');
  });
  it('the template itself fails (it is a template), with every section present', async () => {
    const tpl = readFileSync(resolve(import.meta.dirname, '../../../docs/postmortems/TEMPLATE.md'), 'utf8');
    const errs = check(tpl, today);
    expect(errs.filter((e) => e.startsWith('missing section'))).toEqual([]);
    expect(errs).toContain('no action item');
  });
  it('tracking links written back into the right cell; a checklist replaces an earlier one', () => {
    const md = fx('postmortem-ok.md');
    const a = actionItems(md)[1];
    expect(a).toMatchObject({ n: '2', action: 'alert on rollout errors', owner: 'goutam', due: '2099-01-31', tracking: '' });
    const md2 = setTracking(md, a, 'https://github.com/o/r/issues/2');
    expect(actionItems(md2)[1].tracking).toBe('https://github.com/o/r/issues/2');
    expect(actionItems(md2)[0].tracking).toBe('https://github.com/o/r/issues/1');
    const c1 = withChecklist(md);
    expect(c1).toContain('- [x] preStop 8 -> 12 s (owner goutam, due 2025-12-20): verified by commit abc1234');
    expect(c1).toContain('- [ ] alert on rollout errors (owner goutam, due 2099-01-31)');
    expect(withChecklist(c1).split('### Checklist').length).toBe(2);
    expect(check(c1, today)).toEqual([]);
  });
});
