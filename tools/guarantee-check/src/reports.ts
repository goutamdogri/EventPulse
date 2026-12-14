// Test reports the checker reads (S3-F9). `make test-e2e` and `make correctness` run Vitest with the JSON reporter;
// `guarantee-check stamp` turns that output into docs/generated/test-reports/<suite>.json: the result of every
// test plus WHICH SOURCE it ran against (a hash of the source and test files, see source-hash.ts), so a report
// that no longer matches the code is detected as stale, in CI too.

export type TestStatus = 'passed' | 'failed' | 'skipped' | 'pending' | 'todo' | string;

export interface ReportTest {
  file: string;
  title: string;
  status: TestStatus;
}

export interface StampedReport {
  suite: string;
  generatedAt: string;
  commit: string;
  dirty: boolean;
  sourceHash: string;
  success: boolean;
  numTotalTests: number;
  tests: ReportTest[];
}

/** Vitest --reporter=json output -> the tests (file relative to the repo, full title, status). Pure. */
export function testsOf(vitest: any, repoRoot: string): ReportTest[] {
  const out: ReportTest[] = [];
  for (const f of vitest?.testResults ?? []) {
    const file = String(f.name ?? '').startsWith(repoRoot) ? String(f.name).slice(repoRoot.length).replace(/^\/+/, '') : String(f.name ?? '');
    for (const a of f.assertionResults ?? []) out.push({ file, title: String(a.fullName ?? a.title), status: String(a.status) });
    // A file that failed before collecting any test (import error, beforeAll throw) has no assertions: keep it
    // visible as a failed pseudo-test so it cannot hide a referenced id.
    if ((f.assertionResults ?? []).length === 0 && f.status === 'failed') out.push({ file, title: `(file failed: ${String(f.message ?? '').slice(0, 200)})`, status: 'failed' });
  }
  return out;
}

/**
 * Playwright --reporter=json output -> the tests (Stage 9 dashboard plan, step 8: the browser suites). The title is
 * the describe titles and the test's, joined like Vitest's fullName. A test counts as passed only when it ran as
 * expected; flaky (passed on a retry) stays "flaky", so it never proves a claim. Files are relative to the repo, from
 * the report's rootDir (the testDir). Pure.
 */
export function testsOfPlaywright(pw: any, repoRoot: string): ReportTest[] {
  const out: ReportTest[] = [];
  const root = String(pw?.config?.rootDir ?? '');
  const rel = (f: string) => {
    const abs = f.startsWith('/') ? f : root ? `${root.replace(/\/+$/, '')}/${f}` : f;
    return abs.startsWith(repoRoot) ? abs.slice(repoRoot.length).replace(/^\/+/, '') : abs;
  };
  const status = (t: any) => (t.status === 'expected' ? 'passed' : t.status === 'unexpected' ? 'failed' : String(t.status));
  const walk = (suite: any, titles: string[]) => {
    for (const spec of suite.specs ?? [])
      for (const t of spec.tests ?? [])
        out.push({ file: rel(String(spec.file ?? suite.file ?? '')), title: [...titles, spec.title].join(' '), status: status(t) });
    for (const s of suite.suites ?? []) walk(s, [...titles, s.title]);
  };
  // the top-level suites are the files: their title is the file name, not a describe
  for (const file of pw?.suites ?? []) walk(file, []);
  // an error outside any test (a spec that failed to load, a global setup that threw) keeps the report failed
  for (const e of pw?.errors ?? []) out.push({ file: '', title: `(run error: ${String(e?.message ?? e).slice(0, 200)})`, status: 'failed' });
  return out;
}

/** Either reporter's JSON -> success, count and tests. Playwright's is told apart by its `stats` and `suites`. */
export function normalizeReport(raw: any, repoRoot: string): { success: boolean; numTotalTests: number; tests: ReportTest[] } {
  if (raw && raw.stats && Array.isArray(raw.suites)) {
    const tests = testsOfPlaywright(raw, repoRoot);
    const success = (raw.stats.unexpected ?? 0) === 0 && (raw.stats.flaky ?? 0) === 0 && (raw.errors ?? []).length === 0 && tests.length > 0;
    return { success, numTotalTests: tests.length, tests };
  }
  return { success: raw?.success === true, numTotalTests: raw?.numTotalTests ?? 0, tests: testsOf(raw, repoRoot) };
}

/** "[G2.same-chunk-twice] ..." -> ["G2.same-chunk-twice"]. */
export const TEST_ID_RE = /\[(G\d+\.[A-Za-z0-9][A-Za-z0-9.-]*)\]/g;
export const idsOf = (title: string) => [...title.matchAll(TEST_ID_RE)].map((m) => m[1]);
