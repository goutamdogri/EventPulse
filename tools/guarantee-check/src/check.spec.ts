import { checkGuarantees } from './check.ts';
import type { CheckInput } from './check.ts';
import { parseDoc } from './doc.ts';
import { hashFiles } from './source-hash.ts';
import { idsOf, normalizeReport, testsOf } from './reports.ts';

const claim = (id: string, refs: string, extra = '') => `### ${id} Title of ${id}
- Claim: something holds.
- Conditions: defaults.
- Mechanism: a key.
- Proved by: ${refs}
- Not guaranteed: other things.${extra}
`;

const GOOD_DOC = `# Delivery guarantees

${claim('G1', '[test: G1.a]')}
${claim('G2', '[test: G2.a] [test: G2.crash]')}
## Not guaranteed
- Global ordering.
`;

const report = (suite: string, tests: [string, string][], hash = 'H') => ({
  suite,
  generatedAt: '2026-11-28T00:00:00Z',
  commit: 'abc1234',
  dirty: false,
  sourceHash: hash,
  success: true,
  numTotalTests: tests.length,
  tests: tests.map(([title, status]) => ({ file: 'test/x.e2e-spec.ts', title, status })),
});

function input(o: Partial<CheckInput> = {}): CheckInput {
  return {
    doc: GOOD_DOC,
    reports: [
      report('e2e', [
        ['suite [G1.a] works', 'passed'],
        ['suite [G2.a] works', 'passed'],
        ['crash matrix [G2.crash] consumer:x', 'passed'],
        ['crash matrix [G2.crash] api:y', 'passed'],
      ]),
    ],
    requiredSuites: ['e2e'],
    sourceHash: 'H',
    matrix: { generatedAt: '2026-11-28T00:00:00Z', commit: 'abc1234', pointsHash: 'P', results: [{ point: 'consumer:x', crashed: true, lost: 0, duplicatesStored: 0 }, { point: 'api:y', crashed: true, lost: 0, duplicatesStored: 0 }] },
    pointNames: ['consumer:x', 'api:y'],
    pointsHash: 'P',
    ...o,
  };
}

const errorsOf = (o: Partial<CheckInput>) => checkGuarantees(input(o)).errors.join('\n');

describe('guarantee-check', () => {
  it('a good document, current reports and a clean matrix pass', () => {
    const r = checkGuarantees(input());
    expect(r.errors).toEqual([]);
    expect(r.ok).toBe(true);
    expect(r.claims.map((c) => [c.id, c.ok, c.refs.map((x) => x.tests)])).toEqual([['G1', true, [1]], ['G2', true, [1, 2]]]);
  });

  it('a claim without a test reference fails', () => {
    expect(errorsOf({ doc: GOOD_DOC.replace('[test: G1.a]', 'see the code') })).toMatch(/G1 \(line \d+\): no test reference in "Proved by"/);
  });

  it('a missing field fails', () => {
    expect(errorsOf({ doc: GOOD_DOC.replace('- Mechanism: a key.\n', '') })).toMatch(/G1 \(line \d+\): missing field "- Mechanism:"/);
  });

  it('a referenced id that no test has (renamed or removed) fails', () => {
    expect(errorsOf({ doc: GOOD_DOC.replace('[test: G1.a]', '[test: G1.gone]') })).toMatch(/G1: \[test: G1.gone\] does not exist in any report/);
  });

  it('a failed test fails', () => {
    const reports = [report('e2e', [['suite [G1.a] works', 'failed'], ['suite [G2.a] works', 'passed'], ['m [G2.crash] consumer:x', 'passed']])];
    expect(errorsOf({ reports })).toMatch(/G1: \[test: G1.a\] FAILED: e2e > suite \[G1.a\] works/);
  });

  it('a skipped test fails (a skipped proof proves nothing), also when only ONE of the rows of an id is skipped', () => {
    const reports = [report('e2e', [['suite [G1.a] works', 'passed'], ['suite [G2.a] works', 'passed'], ['m [G2.crash] consumer:x', 'passed'], ['m [G2.crash] api:y', 'skipped']])];
    expect(errorsOf({ reports })).toMatch(/G2: \[test: G2.crash\] was skipped, not run: e2e > m \[G2.crash\] api:y/);
  });

  it('a stale report (made from other source) and a missing one fail', () => {
    expect(errorsOf({ sourceHash: 'OTHER' })).toMatch(/report e2e: STALE, made at abc1234 on .* from other source/);
    expect(errorsOf({ requiredSuites: ['e2e', 'correctness'] })).toMatch(/report correctness: missing/);
  });

  it('a stale crash matrix (points.ts changed since) fails', () => {
    expect(errorsOf({ pointsHash: 'NEW' })).toMatch(/crash matrix: STALE, generated .* before the last change to packages\/fault-injector\/src\/points.ts/);
  });

  it('an incomplete crash matrix (a registered point without a row) fails', () => {
    expect(errorsOf({ pointNames: ['consumer:x', 'api:y', 'relay:z'] })).toMatch(/crash matrix: no row for crash point relay:z/);
  });

  it('a crash matrix row with loss, a double store, or no real crash fails', () => {
    const matrix = { ...input().matrix!, results: [{ point: 'consumer:x', crashed: true, lost: 3, duplicatesStored: 0 }, { point: 'api:y', crashed: false, lost: 0, duplicatesStored: 2 }] };
    const e = errorsOf({ matrix });
    expect(e).toMatch(/consumer:x: 3 event\(s\) LOST/);
    expect(e).toMatch(/api:y: 2 event\(s\) STORED TWICE/);
    expect(e).toMatch(/api:y: the process did not crash at the point/);
    expect(errorsOf({ matrix: null })).toMatch(/crash-matrix.json missing/);
  });

  it('a [test: id] in prose outside a claim must exist too; a claim id used twice fails', () => {
    expect(errorsOf({ doc: `${GOOD_DOC}\nSee also [test: G9.nope].\n` })).toMatch(/\[test: G9.nope\] does not exist/);
    expect(errorsOf({ doc: `${GOOD_DOC}\n${claim('G1', '[test: G1.a]')}` })).toMatch(/G1 \(line \d+\): claim id used twice/);
  });
});

describe('parsing', () => {
  it('claims end at the next heading; continuation lines join the field; refs only from "Proved by"', () => {
    const d = parseDoc(`### G4 Ordering\n- Claim: per key.\n- Proved by: [test: G4.a]\n  [test: G4.b]\n- Not guaranteed: global [test: G5.x] order.\n### G5 Late\n- Claim: late.\n## Other\n- Proved by: [test: G9.z]\n`);
    expect(d.claims.map((c) => [c.id, c.refs])).toEqual([['G4', ['G4.a', 'G4.b']], ['G5', []]]);
    expect(d.allRefs.map((r) => r.id)).toEqual(['G4.a', 'G4.b', 'G5.x', 'G9.z']);
  });

  it('test ids from titles; vitest JSON to report tests (repo-relative files, failed files kept)', () => {
    expect(idsOf('suite [G2.crash-matrix] consumer:after-db-commit')).toEqual(['G2.crash-matrix']);
    expect(idsOf('[setup] no id here')).toEqual([]);
    const tests = testsOf(
      {
        testResults: [
          { name: '/repo/tests/a.e2e-spec.ts', status: 'passed', assertionResults: [{ fullName: 'd [G1.a] x', status: 'passed' }] },
          { name: '/repo/tests/b.e2e-spec.ts', status: 'failed', message: 'beforeAll threw', assertionResults: [] },
        ],
      },
      '/repo',
    );
    expect(tests).toEqual([{ file: 'tests/a.e2e-spec.ts', title: 'd [G1.a] x', status: 'passed' }, { file: 'tests/b.e2e-spec.ts', title: '(file failed: beforeAll threw)', status: 'failed' }]);
  });

  it('playwright JSON: nested titles, repo-relative files, only "expected" passes, run errors fail the report', () => {
    const pw = (over: Record<string, unknown> = {}) => ({
      config: { rootDir: '/repo/apps/dashboard/e2e' },
      suites: [
        {
          title: 'live.spec.ts',
          file: 'live.spec.ts',
          specs: [{ title: '[G40.live] goes live', file: 'live.spec.ts', tests: [{ status: 'expected' }] }],
          suites: [
            {
              title: 'gateways',
              file: 'live.spec.ts',
              specs: [{ title: '[G40.offline] offline', file: 'live.spec.ts', tests: [{ status: 'unexpected' }] }],
            },
          ],
        },
      ],
      errors: [],
      stats: { expected: 1, unexpected: 1, flaky: 0, skipped: 0 },
      ...over,
    });
    const r = normalizeReport(pw(), '/repo');
    expect(r.tests).toEqual([
      { file: 'apps/dashboard/e2e/live.spec.ts', title: '[G40.live] goes live', status: 'passed' },
      { file: 'apps/dashboard/e2e/live.spec.ts', title: 'gateways [G40.offline] offline', status: 'failed' },
    ]);
    expect(r).toMatchObject({ success: false, numTotalTests: 2 });
    expect(normalizeReport(pw({ stats: { expected: 2, unexpected: 0, flaky: 0 } }), '/repo').success).toBe(true);
    expect(normalizeReport(pw({ stats: { expected: 1, unexpected: 0, flaky: 1 } }), '/repo').success).toBe(false);
    const broken = normalizeReport(pw({ errors: [{ message: 'no such file' }], stats: { expected: 2, unexpected: 0 } }), '/repo');
    expect(broken.success).toBe(false);
    expect(broken.tests.at(-1)).toMatchObject({ title: '(run error: no such file)', status: 'failed' });
    expect(normalizeReport({ success: true, numTotalTests: 0, testResults: [] }, '/repo')).toEqual({ success: true, numTotalTests: 0, tests: [] });
  });

  it('source hash: order of files does not matter, any content change does', () => {
    const a = hashFiles([{ path: 'x', content: '1' }, { path: 'y', content: '2' }]);
    expect(hashFiles([{ path: 'y', content: '2' }, { path: 'x', content: '1' }])).toBe(a);
    expect(hashFiles([{ path: 'x', content: '1' }, { path: 'y', content: '3' }])).not.toBe(a);
  });
});

// --- S4-F10: the analytics claims (stream suites) and the embedded freshness ----------------------------------------
import { FRESHNESS_END, FRESHNESS_START, checkFreshness, embedFreshness, renderFreshness } from './freshness.ts';
import type { FreshnessFile } from './freshness.ts';
import { REQUIRED_SUITES } from './cli-config.ts';

describe('guarantee-check: the stream suites (S4-F10)', () => {
  const STREAM_DOC = `${GOOD_DOC}\n${claim('G11', '[test: G11.golden] [test: G11.property-ooo]')}`;
  const withStream = (tests: [string, string][]) =>
    input({
      doc: STREAM_DOC,
      requiredSuites: ['e2e', 'stream-unit', 'stream-e2e'],
      reports: [...input().reports, report('stream-unit', tests.filter(([t]) => t.includes('property'))), report('stream-e2e', tests.filter(([t]) => !t.includes('property')))],
    });

  it('the required suites include the stream reports, the processor integration tests and the query API', () => {
    expect(REQUIRED_SUITES).toEqual(expect.arrayContaining(['stream-unit', 'stream-e2e', 'processor-int', 'query-api-e2e', 'sink-clickhouse-e2e', 'correctness']));
  });

  it('a claim proved by tests of two stream suites passes', () => {
    const r = checkGuarantees(withStream([['golden [G11.golden] exact', 'passed'], ['property [G11.property-ooo] within', 'passed']]));
    expect(r.errors).toEqual([]);
    expect(r.claims.find((c) => c.id === 'G11')!.ok).toBe(true);
  });

  it('removing one mapped stream test fails the check (the negative case of the checker itself)', () => {
    const errors = checkGuarantees(withStream([['golden [G11.golden] exact', 'passed']])).errors.join('\n');
    expect(errors).toMatch(/G11: \[test: G11\.property-ooo\] does not exist in any report/);
  });

  it('a missing stream-e2e report fails', () => {
    const i = withStream([['property [G11.property-ooo] within', 'passed']]);
    expect(checkGuarantees({ ...i, reports: i.reports.filter((r) => r.suite !== 'stream-e2e') }).errors.join('\n')).toMatch(/report stream-e2e: missing/);
  });
});

describe('guarantee-check: Stage 5 (G19 to G25)', () => {
  it('the required suites include the limiter and SSRF unit tables, tests/rules and tests/isolation', () => {
    expect(REQUIRED_SUITES).toEqual(expect.arrayContaining(['ratelimit-unit', 'ssrf-guard-unit', 'rules-e2e', 'isolation-e2e', 'ingest-api-e2e', 'correctness']));
  });

  it('a measurement file in the reports folder is reported, not a crash (it used to throw "r.tests is not iterable")', () => {
    const i = input();
    const r = checkGuarantees({ ...i, reports: [...i.reports, { generated_at: 'x', per_tenant: [], __file: 'isolation.json' } as any] });
    expect(r.errors.join('\n')).toMatch(/report #\d+ \(isolation\.json\): not a stamped test report/);
    expect(r.claims.every((c) => c.ok)).toBe(true); // the real reports still count
  });
});

describe('guarantee-check: embedded freshness (G18)', () => {
  const f: FreshnessFile = {
    generatedAt: '2026-11-29T00:21:35.707Z',
    target_p99_s: 5,
    rounds: 31,
    paths: {
      raw: { samples: 31, p50_s: 1.2, p99_s: 1.478, timeouts: 0, meets_target: true },
      processor: { samples: 31, p50_s: 2.032, p99_s: 2.293, timeouts: 0, meets_target: true },
    },
  };
  const doc = `# x\n\n${FRESHNESS_START}\nold numbers\n${FRESHNESS_END}\n\nafter\n`;

  it('renders one row per path, Path B first, with p50 / p99 and the target', () => {
    const md = renderFreshness(f);
    expect(md).toContain('target p99 ≤ 5 s');
    expect(md.indexOf('Path B')).toBeLessThan(md.indexOf('raw events'));
    expect(md).toContain('| Path B aggregates (processor, the default source) | 31 | 2.03 s | 2.29 s | 0 | yes |');
  });

  it('embed replaces only the block; check is clean after the embed and stale before it', () => {
    expect(checkFreshness(doc, f).join()).toMatch(/STALE/);
    const out = embedFreshness(doc, f);
    expect(out.startsWith('# x\n\n')).toBe(true);
    expect(out.endsWith('\n\nafter\n')).toBe(true);
    expect(checkFreshness(out, f)).toEqual([]);
  });

  it('no block or no measurement fails; the check runs only when the CLI passes the file', () => {
    expect(checkFreshness('# x', f).join()).toMatch(/no freshness block/);
    expect(checkFreshness(embedFreshness(doc, f), null).join()).toMatch(/freshness.json missing/);
    expect(checkGuarantees(input({ freshness: null })).errors.join()).toMatch(/no freshness block/);
    expect(checkGuarantees(input()).errors).toEqual([]);
  });
});
