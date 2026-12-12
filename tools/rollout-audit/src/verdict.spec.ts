import { DEFAULT_THRESHOLDS, judge, type K6Phase, type Measurements } from './verdict.ts';

const phase = (ok: number, extra: Record<string, number> = {}, seconds = 60): K6Phase => {
  const failed = Object.values(extra).reduce((a, b) => a + b, 0);
  return { requests: ok + failed, failed, by_status: { '202': ok, ...extra }, latency_ms: { 'p(99)': 20 }, dropped_iterations: 0, seconds };
};
const clean = (): Measurements => ({
  phases: { before: phase(12_000), during: phase(18_000, {}, 90), after: phase(12_000) },
  stored: { distinct: 42_000, rows: 42_010, drained: true },
  lag: { 'sink-clickhouse': { baseline: 5, end: 3 }, processor: { baseline: 0, end: 120 } },
  pages_fired: [],
  rollout: { completed: true, seconds: 74 },
  restarts: 0,
  rebalances: 6,
});

describe('judge (step 9.1 pass conditions)', () => {
  it('a clean run passes, totals add up', () => {
    const v = judge(clean());
    expect(v.failures).toEqual([]);
    expect(v.clean).toBe(true);
    expect(v.totals).toMatchObject({ requests: 42_000, accepted: 42_000, failed: 0, lost: 0, duplicates: 10, duplicate_bound: 840 });
  });

  it('one failed request fails the run, and says in which phase', () => {
    const m = clean();
    m.phases.during = phase(17_999, { other_5xx: 1 }, 90);
    m.stored.distinct = 41_999;
    const v = judge(m);
    expect(v.clean).toBe(false);
    expect(v.failures[0]).toMatch(/1 failed request.*during 1.*other_5xx/);
  });

  it('connection errors count as failures', () => {
    const m = clean();
    m.phases.during = phase(17_995, { network_error: 5 }, 90);
    m.stored.distinct = 41_995;
    expect(judge(m).totals.failed).toBe(5);
  });

  it('429s are not failures; a jump during the rollout is a warning', () => {
    const m = clean();
    m.phases.during = phase(17_900, { '429': 100 }, 90);
    m.stored.distinct = 41_900;
    const v = judge(m);
    expect(v.clean).toBe(true);
    expect(v.totals.rate_limited).toBe(100);
    expect(v.warnings.join()).toMatch(/429s rose during the rollout/);
  });

  it('an acknowledged event missing from ClickHouse fails', () => {
    const m = clean();
    m.stored.distinct = 41_999;
    expect(judge(m).failures.join()).toMatch(/1 acknowledged event\(s\) missing/);
  });

  it('not drained is a failure of its own (lost cannot be decided)', () => {
    const m = clean();
    m.stored = { distinct: 30_000, rows: 30_000, drained: false };
    const f = judge(m).failures.join();
    expect(f).toMatch(/not drained/);
    expect(f).not.toMatch(/missing/);
  });

  it('stored beyond the 202s is fine up to the answers without a verdict', () => {
    const m = clean();
    m.phases.during = phase(17_997, { other_5xx: 3 }, 90);
    m.stored.distinct = 41_999; // 2 of the 3 unknown were stored
    expect(judge(m).failures.join()).not.toMatch(/beyond the 202s/);
    m.stored.distinct = 42_001; // 4 > 3
    expect(judge(m).failures.join()).toMatch(/beyond the 202s/);
  });

  it('duplicates above the bound fail; the floor protects short runs', () => {
    const m = clean();
    m.stored.rows = m.stored.distinct + 841;
    expect(judge(m).failures.join()).toMatch(/841 duplicate row\(s\).*bound 840/);
    const short = clean();
    short.phases = { before: phase(100), during: phase(100), after: phase(100) };
    short.stored = { distinct: 300, rows: 340, drained: true };
    expect(judge(short, DEFAULT_THRESHOLDS).failures).toEqual([]);
  });

  it('lag above baseline + slack fails; missing lag data only warns', () => {
    const m = clean();
    m.lag.processor = { baseline: 0, end: 201 };
    m.lag.notifier = { baseline: null, end: null };
    const v = judge(m);
    expect(v.failures.join()).toMatch(/lag of processor did not return/);
    expect(v.warnings.join()).toMatch(/lag of notifier: no data/);
  });

  it('a page, an incomplete rollout or a restart each fail', () => {
    const m = clean();
    m.pages_fired = ['IngestAvailabilityBurnFast'];
    m.rollout = { completed: false, seconds: 600, detail: 'timeout' };
    m.restarts = 1;
    const f = judge(m).failures;
    expect(f).toHaveLength(3);
    expect(f.join()).toMatch(/IngestAvailabilityBurnFast.*timeout.*restart/s);
  });
});
