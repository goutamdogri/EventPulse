import { classifyRecords, committedSum, evaluate, groupLag, sinkDeltas } from './checks.ts';
import type { ScannedRecord } from './checks.ts';
import { formatReport } from './format.ts';
import type { K6Summary, LogScan, RunFacts, SinkStats, Snapshot } from './types.ts';

const parts = (highs: number[], lows: number[] = highs.map(() => 0)) => highs.map((high, partition) => ({ partition, low: lows[partition], high }));
const sink = (o: Partial<SinkStats> = {}): SinkStats => ({ url: 'http://s1', uptime_s: 1000, written: 0, dead_letters: 0, token_dropped_rows: 0, ...o });
const snap = (o: Partial<Snapshot> = {}): Snapshot => ({
  taken_at: '2026-11-22T10:00:00.000Z',
  topic: 'events.raw',
  dlq_topic: 'events.dlq',
  group: 'sink-clickhouse',
  raw: parts([100, 100]),
  dlq: parts([0]),
  committed: [{ partition: 0, offset: 100 }, { partition: 1, offset: 100 }],
  db: { rows_final: 200, rows_stored: 200 },
  api: { url: 'api', uptime_s: 1000, acked: 50, failed: 0, http_202: 50, by503: {} },
  sinks: [sink({ written: 200 })],
  notes: [],
  ...o,
});
const END_AT = '2026-11-22T10:01:00.000Z'; // 60 s later
const k6 = (o: Partial<K6Summary> = {}): K6Summary => ({ sent: 1000, by_status: { '202': 1000, '4xx': 0, '503': 0, other: 0 }, network_errors: 0, ...o });
const scan = (o: Partial<LogScan> = {}): LogScan => ({
  committed_records: 1000, read: 1000, first_copies_stored: 1000, extra_copies: 0, conflicting_copies: 0, dead_lettered: 0, missing: 0, missing_sample: [],
  run_tenants: ['acme'], run_from: '2026-11-22T10:00:01.000Z', run_to: '2026-11-22T10:00:59.000Z', complete: true, ...o,
});
const facts = (o: Partial<RunFacts> = {}): RunFacts => ({
  run_id: 'a1b2c3d4', rows_distinct: 1000, copies_unmerged: 0, freshness_p50_s: 0.2, freshness_p99_s: 1.1, dlq_new_total: 0, dlq_run: 0, lag_end: 0, drained: true, drain_waited_s: 1,
  log: scan(), agg: { status: 'ok', detail: '120 window(s) equal', windows: 120, differing: 0 }, ...o,
});

/** A clean run: 1000 sent, 1000 acked, 1000 new records, 1000 events stored, no duplicates. */
function clean() {
  const start = snap();
  const end = snap({
    taken_at: END_AT,
    raw: parts([600, 600]),
    committed: [{ partition: 0, offset: 600 }, { partition: 1, offset: 600 }],
    db: { rows_final: 1200, rows_stored: 1200 },
    api: { url: 'api', uptime_s: 1060, acked: 1050, failed: 0, http_202: 1050, by503: {} },
    sinks: [sink({ uptime_s: 1060, written: 1200 })],
  });
  return { start, end };
}
const status = (r: ReturnType<typeof evaluate>, id: string) => r.checks.find((c) => c.id === id)?.status;

describe('evaluate (S2-F7 reconciliation, ClickHouse since S4-F9)', () => {
  it('clean run: every check OK, RECONCILED, exit 0', () => {
    const { start, end } = clean();
    const r = evaluate(start, end, k6(), facts());
    expect(r.checks.map((c) => `${c.id}:${c.status}`)).toEqual(['A:ok', 'B:ok', 'C:ok', 'D:ok', 'E:ok', 'F:ok', 'G:ok', 'H:ok', 'I:ok', 'J:ok', 'K:skipped', 'L:skipped', 'M:ok']);
    expect(r).toMatchObject({ result: 'RECONCILED', exit_code: 0, findings: [] });
    expect(r.numbers).toMatchObject({ acked_202: 1000, kafka_records_delta: 1000, rows_distinct_run: 1000, committed_delta: 1000, unexplained: 0, extra_copies: 0, rows_new_total: 1000 });
  });

  it('acked > Kafka offsets: check C fails as "acknowledged but not in the log", exit 1', () => {
    const { start, end } = clean();
    end.raw = parts([599, 600]); // one record short
    const r = evaluate(start, end, k6(), facts());
    expect(status(r, 'C')).toBe('fail');
    expect(r.exit_code).toBe(1);
    expect(r.findings.join()).toMatch(/ACKNOWLEDGED BUT NOT IN THE LOG: 1/);
  });

  it('events < acked: check E fails as "acknowledged but missing from ClickHouse", exit 1', () => {
    const { start, end } = clean();
    const r = evaluate(start, end, k6(), facts({ rows_distinct: 997 }));
    expect(status(r, 'E')).toBe('fail');
    expect(r.exit_code).toBe(1);
    expect(r.findings.join()).toMatch(/MISSING FROM CLICKHOUSE: 3/);
  });

  it('events > acked (503 but stored): reported as extra, still exit 0', () => {
    const { start, end } = clean();
    end.raw = parts([610, 610]); // 20 records written whose batch was answered 503
    const r = evaluate(start, end, k6({ sent: 1020, by_status: { '202': 1000, '4xx': 0, '503': 20, other: 0 } }), facts({ rows_distinct: 1020 }));
    expect(status(r, 'E')).toBe('finding');
    expect(status(r, 'D')).toBe('finding');
    expect(r).toMatchObject({ result: 'RECONCILED', exit_code: 0 });
    expect(r.numbers.written_not_acked).toBe(20);
  });

  it('dead-lettered events of the run are subtracted from the expected rows', () => {
    const { start, end } = clean();
    const r = evaluate(start, end, k6(), facts({ rows_distinct: 998, dlq_run: 2, dlq_new_total: 3 }));
    expect(status(r, 'E')).toBe('ok');
    expect(r.findings.join()).toMatch(/1 new record\(s\) not from this run/);
  });

  it('lag > 0 after the timeout: NOT DRAINED, exit 2 (and no critical failure)', () => {
    const { start, end } = clean();
    const r = evaluate(start, end, k6(), facts({ drained: false, lag_end: 120, rows_distinct: 1000 }));
    expect(status(r, 'I')).toBe('not_drained');
    expect(r).toMatchObject({ result: 'NOT DRAINED', exit_code: 2 });
  });

  it('not drained and rows still missing: E is "not final", NOT a false loss (exit 2, not 1)', () => {
    const { start, end } = clean();
    const r = evaluate(start, end, k6(), facts({ drained: false, lag_end: 500, rows_distinct: 500 }));
    expect(status(r, 'E')).toBe('finding');
    expect(r.findings.join()).toMatch(/not final: 500/);
    expect(r).toMatchObject({ result: 'NOT DRAINED', exit_code: 2 });
  });

  it('a critical failure that does not depend on the drain (C: not in the log) still wins (exit 1)', () => {
    const { start, end } = clean();
    end.raw = parts([590, 600]);
    const r = evaluate(start, end, k6(), facts({ drained: false, lag_end: 5, rows_distinct: 990 }));
    expect(status(r, 'C')).toBe('fail');
    expect(r.exit_code).toBe(1);
  });

  it('log start offset moved: retention finding printed', () => {
    const { start, end } = clean();
    end.raw = parts([600, 600], [40, 0]);
    const r = evaluate(start, end, k6(), facts());
    expect(status(r, 'H')).toBe('finding');
    expect(r.findings.join()).toMatch(/retention deleted 40 record\(s\) on partition\(s\) 0/);
  });

  it('API counter disagrees with the 202s: B fails (critical)', () => {
    const { start, end } = clean();
    end.api!.acked = 1040; // delta 990
    const r = evaluate(start, end, k6(), facts());
    expect(status(r, 'B')).toBe('fail');
    expect(r.exit_code).toBe(1);
  });

  it('other traffic during the run (freshness prober): B and D subtract it and name it, RECONCILED', () => {
    const { start, end } = clean();
    end.api!.acked = 1056; // 1000 of the run + 6 probe events
    end.raw = parts([603, 603]); // 6 more records in the log
    end.committed = [{ partition: 0, offset: 603 }, { partition: 1, offset: 603 }];
    const r = evaluate(start, end, k6(), facts({ other_traffic: { rows: 6, by_tenant: { __probe: 6 } } }));
    expect(status(r, 'B')).toBe('ok');
    expect(r.checks.find((c) => c.id === 'B')?.detail).toContain('1006 acked - 6 other traffic (other traffic: __probe 6)');
    expect(status(r, 'D')).toBe('ok');
    expect(r.numbers).toMatchObject({ other_traffic: 6, written_not_acked: 0 });
    expect(formatReport(r, 'x')).toContain('other traffic during the run: 6');
  });

  it('other traffic does not hide a counting bug: B still fails when the API counted more than k6 + other tenants', () => {
    const { start, end } = clean();
    end.api!.acked = 1060; // 10 more than the run, but only 6 stored events of other tenants
    const r = evaluate(start, end, k6(), facts({ other_traffic: { rows: 6, by_tenant: { __probe: 6 } } }));
    expect(status(r, 'B')).toBe('fail');
    expect(r.exit_code).toBe(1);
  });

  it('other traffic unknown (query failed): B behaves as before', () => {
    const { start, end } = clean();
    end.api!.acked = 1056;
    expect(status(evaluate(start, end, k6(), facts({ other_traffic: null })), 'B')).toBe('fail');
  });

  it('API restarted during the run: B skipped, not failed', () => {
    const { start, end } = clean();
    end.api!.uptime_s = 10;
    end.api!.acked = 3;
    expect(status(evaluate(start, end, k6(), facts()), 'B')).toBe('skipped');
  });

  it('sink crash + restart: F reports the new process best-effort; token-dropped rows show in G; no loss decided by counters', () => {
    const { start, end } = clean();
    // The old process died; the new one (uptime 20 s) re-read 150 records whose batches ClickHouse dropped by token.
    end.sinks = [sink({ uptime_s: 20, written: 650, token_dropped_rows: 150 })];
    const r = evaluate(start, end, k6(), facts());
    expect(status(r, 'F')).toBe('ok');
    expect(status(r, 'G')).toBe('finding');
    expect(r.findings.join()).toMatch(/rows dropped by their batch token 150/);
    expect(r.findings.join()).toMatch(/restarted during the run/);
    expect(r.exit_code).toBe(0); // C, E and J decide loss
  });

  it('no sink reachable: F skipped, J still decides from the log', () => {
    const { start, end } = clean();
    end.sinks = [];
    const r = evaluate(start, end, k6(), facts());
    expect(status(r, 'F')).toBe('skipped');
    expect(status(r, 'J')).toBe('ok');
  });

  it('topic recreated (offsets went backwards): C fails', () => {
    const { start, end } = clean();
    end.raw = parts([10, 10]);
    expect(status(evaluate(start, end, k6(), facts()), 'C')).toBe('fail');
  });

  it('no k6 summary: the k6-based checks are skipped', () => {
    const { start, end } = clean();
    const r = evaluate(start, end, null, facts());
    expect(['A', 'B', 'C', 'E'].map((id) => status(r, id))).toEqual(['skipped', 'skipped', 'skipped', 'skipped']);
  });

  it('the report prints every number and the result line', () => {
    const { start, end } = clean();
    const text = formatReport(evaluate(start, end, k6(), facts()), '(test)');
    expect(text).toContain('RUN a1b2c3d4');
    expect(text).toContain('RESULT: RECONCILED   (exit 0)');
    expect(text).toMatch(/kafka records \(delta\)\s+1000/);
    expect(text).toMatch(/unexplained difference\s+0/);
    expect(text).toMatch(/aggregates\s+120 window\(s\), 0 differ/);
  });
});

describe('helpers', () => {
  it('groupLag: end - committed; never committed = everything in the log', () => {
    expect(groupLag(parts([100, 50], [0, 10]), [{ partition: 0, offset: 90 }, { partition: 1, offset: -1 }])).toBe(10 + 40);
  });

  it('sinkDeltas: a process gone at the end is noted; a long-running one gives deltas', () => {
    const { perProcess, notes } = sinkDeltas([sink({ url: 'a', written: 10 }), sink({ url: 'b' })], [sink({ url: 'a', uptime_s: 2000, written: 50 })], 60);
    expect(notes.join()).toMatch(/b was gone/);
    expect(perProcess[0].written).toBe(40);
  });

  it('committedSum: never-committed partitions count from the log start', () => {
    expect(committedSum(snap({ raw: parts([10, 10], [3, 0]), committed: [{ partition: 1, offset: 7 }] }))).toBe(3 + 7);
  });
});

// --- Stage 3 (S3-F3): API idempotency, where duplicates stop, and the unexplained difference ----------------------
const idem = (o: Partial<Record<string, number>> = {}) => ({ new: 0, replayed: 0, in_progress: 0, payload_mismatch: 0, fail_open: 0, fail_closed: 0, disabled: 0, ...o });

/** 1000 distinct events, 100 of them resent with the same key. */
function stage3(o: { resendsPassApi?: boolean } = {}) {
  const passed = o.resendsPassApi ? 100 : 0; // resends that reached Kafka (fail_open) instead of being replayed
  const start = snap({ api: { ...snap().api!, idem: idem() } });
  const end = snap({
    taken_at: END_AT,
    raw: parts([600 + passed / 2, 600 + passed / 2]),
    committed: [{ partition: 0, offset: 600 + passed / 2 }, { partition: 1, offset: 600 + passed / 2 }],
    db: { rows_final: 1200, rows_stored: 1200 + passed },
    api: {
      url: 'api', uptime_s: 1060, acked: 1050 + passed, failed: 0, http_202: 1150, by503: {},
      idem: o.resendsPassApi ? idem({ fail_open: 1100 }) : idem({ new: 1000, replayed: 100 }),
    },
    sinks: [sink({ uptime_s: 1060, written: 1200 + passed })],
  });
  const summary = k6({ sent: 1100, by_status: { '202': 1100, '4xx': 0, '503': 0, other: 0 }, unique_202: 1000, replayed_202: o.resendsPassApi ? 0 : 100, resends_sent: 100 });
  const log = scan({ committed_records: 1000 + passed, read: 1000 + passed, extra_copies: passed });
  return { start, end, summary, log };
}

describe('evaluate: Stage 3 duplicate accounting (S3-F3) on ClickHouse', () => {
  it('resends stopped at the API: B counts replayed 202s, C/E use distinct events, J and K ok', () => {
    const { start, end, summary, log } = stage3();
    const r = evaluate(start, end, summary, facts({ log }));
    expect(r.checks.map((c) => `${c.id}:${c.status}`)).toEqual(['A:ok', 'B:ok', 'C:ok', 'D:ok', 'E:ok', 'F:ok', 'G:ok', 'H:ok', 'I:ok', 'J:ok', 'K:ok', 'L:skipped', 'M:ok']);
    expect(r.numbers).toMatchObject({ accepted_unique: 1000, api_replayed_delta: 100, unexplained: 0, committed_delta: 1000 });
    expect(r.checks.find((c) => c.id === 'B')!.detail).toBe('1100 == 1000 acked + 100 replayed');
  });

  it('Redis down (fail_open): resends reach Kafka and storage; every extra copy is accounted for from the log', () => {
    const { start, end, summary, log } = stage3({ resendsPassApi: true });
    const r = evaluate(start, end, summary, facts({ log, copies_unmerged: 60 }));
    expect(status(r, 'D')).toBe('finding'); // 100 extra copies in the log
    expect(status(r, 'G')).toBe('finding');
    expect(status(r, 'J')).toBe('ok'); // 1100 committed = 1000 first copies + 100 extra + 0 dead + 0 missing
    expect(status(r, 'K')).toBe('finding'); // REDIS DEGRADED
    expect(r).toMatchObject({ result: 'RECONCILED', exit_code: 0 });
    expect(r.numbers).toMatchObject({ extra_copies: 100, unexplained: 0, written_not_acked: 100, copies_unmerged_run: 60 });
  });

  it('a committed record neither stored nor dead-lettered: J fails (unexplained), exit 1, with a sample', () => {
    const { start, end, summary } = stage3();
    const r = evaluate(start, end, summary, facts({ log: scan({ first_copies_stored: 995, missing: 5, missing_sample: ['0:412 acme/a1b2c3d4-0000-4000-8000-000000000001'] }) }));
    expect(status(r, 'J')).toBe('fail');
    expect(r.numbers.unexplained).toBe(5);
    expect(r.exit_code).toBe(1);
    expect(r.findings.join()).toMatch(/UNEXPLAINED DIFFERENCE.*e\.g\. 0:412 acme\//);
  });

  it('missing records while not drained: J is a finding (not final), never a false failure', () => {
    const { start, end, summary } = stage3();
    const r = evaluate(start, end, summary, facts({ drained: false, lag_end: 5, log: scan({ first_copies_stored: 995, missing: 5 }) }));
    expect(status(r, 'J')).toBe('finding');
    expect(r.exit_code).toBe(2);
  });

  it('the committed range could not be read back (retention, size): J skipped with the reason', () => {
    const { start, end, summary } = stage3();
    const r = evaluate(start, end, summary, facts({ log: scan({ complete: false, read: 0, note: 'retention deleted part of the committed range on partition(s) 1' }) }));
    expect(r.checks.find((c) => c.id === 'J')).toMatchObject({ status: 'skipped', critical: true });
    expect(r.checks.find((c) => c.id === 'J')!.detail).toMatch(/retention deleted/);
  });

  it('conflicting copies (a reused event_id with other content) are reported in G', () => {
    const { start, end, summary } = stage3({ resendsPassApi: true });
    const r = evaluate(start, end, summary, facts({ log: scan({ committed_records: 1100, read: 1100, extra_copies: 100, conflicting_copies: 3 }) }));
    expect(r.checks.find((c) => c.id === 'G')!.detail).toMatch(/conflicting content 3/);
    expect(r.numbers.conflicting_copies).toBe(3);
  });

  it('a Stage 2 k6 summary (no unique_202) falls back to the 202 count', () => {
    const { start, end, log } = stage3();
    const r = evaluate(start, end, k6({ sent: 1000 }), facts({ log }));
    expect(r.numbers.accepted_unique).toBe(1000);
  });

  it('dead letters are counted by dlq_meta rows (one per source record, however often published)', () => {
    const { start, end, summary } = stage3();
    start.db.dlq_meta_rows = 7;
    end.db.dlq_meta_rows = 8;
    const r = evaluate(start, end, summary, facts({ rows_distinct: 999, dlq_run: 1, dlq_new_total: 2, log: scan({ first_copies_stored: 999, dead_lettered: 1 }) }));
    expect(r.numbers.dead_letters_new).toBe(1);
    expect(status(r, 'J')).toBe('ok');
    expect(status(r, 'E')).toBe('ok');
  });

  it('L: outbox drained is ok; a row older than 60 s at the end is a finding, never critical', () => {
    const { start, end, summary, log } = stage3();
    end.db.outbox = { unpublished: 0, oldest_age_s: null };
    expect(status(evaluate(start, end, summary, facts({ log })), 'L')).toBe('ok');
    end.db.outbox = { unpublished: 3, oldest_age_s: 2 };
    expect(status(evaluate(start, end, summary, facts({ log })), 'L')).toBe('ok'); // moving
    end.db.outbox = { unpublished: 40, oldest_age_s: 75 };
    const r = evaluate(start, end, summary, facts({ log }));
    expect(r.checks.find((c) => c.id === 'L')).toMatchObject({ status: 'finding', critical: false });
    expect(r.checks.find((c) => c.id === 'L')!.detail).toMatch(/40 unpublished row\(s\), oldest 75 s: RELAY STUCK/);
  });
});

describe('evaluate: aggregates (S4-F9, check M)', () => {
  it('Path B different from the reference: a finding, never critical', () => {
    const { start, end } = clean();
    const r = evaluate(start, end, k6(), facts({ agg: { status: 'different', detail: '4 of 120 window(s) differ after 90s', windows: 120, differing: 4 } }));
    expect(r.checks.find((c) => c.id === 'M')).toMatchObject({ status: 'finding', critical: false });
    expect(r.exit_code).toBe(0);
    expect(r.numbers.agg_windows_differing).toBe(4);
  });

  it('AUDIT_AGG=off: skipped', () => {
    const { start, end } = clean();
    expect(status(evaluate(start, end, k6(), facts({ agg: { status: 'skipped', detail: 'AUDIT_AGG=off' } })), 'M')).toBe('skipped');
  });
});

describe('classifyRecords (check J from the log)', () => {
  const rec = (partition: number, offset: number, id?: string, content = 'c'): ScannedRecord => ({ partition, offset, ...(id ? { tenant: 'acme', eventId: id, content } : {}) });

  it('first copy, extra copies (one conflicting), dead-lettered by source offset, missing and undecodable', () => {
    const records = [rec(0, 0, 'e1'), rec(0, 1, 'e2'), rec(1, 0, 'e1'), rec(1, 1, 'e1', 'other'), rec(0, 2), rec(0, 3, 'e3'), rec(1, 2)];
    const r = classifyRecords(records, new Set(['acme|e1', 'acme|e2']), new Set(['0:2']));
    expect(r).toMatchObject({ first_copies_stored: 2, extra_copies: 2, conflicting_copies: 1, dead_lettered: 1, missing: 2 });
    expect(r.missing_sample).toEqual(['0:3 acme/e3', '1:2 (undecodable)']);
  });

  it('nothing committed: all zero', () => {
    expect(classifyRecords([], new Set(), new Set())).toMatchObject({ first_copies_stored: 0, extra_copies: 0, dead_lettered: 0, missing: 0 });
  });
});
