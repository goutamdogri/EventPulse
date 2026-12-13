import { Assembler, EvalWatermark, seriesKey } from './assembler.js';
import type { AggregateRecord } from './assembler.js';
import { Evaluator } from './evaluator.js';
import type { LoadedRule } from './evaluator.js';

const MIN = 60_000;
const T0 = Date.UTC(2026, 11, 4, 10, 0);

const rec = (o: Partial<AggregateRecord> & { start: number; cnt: number }): AggregateRecord => ({
  tenant_id: 't1', type: 'order.failed', window: '1m', window_start: o.start, window_end: o.start + MIN, src_partition: 0,
  value_cnt: o.cnt, sum_value: o.cnt, min_value: 1, max_value: 1, max_received_at: null, contributions: o.cnt,
  version: 2 * o.cnt + 1, is_final: true, kind: 'final', watermark_ms: null, emitted_at: 0, processor_id: 'test', ...o,
});

const rule = (over: Partial<LoadedRule['def']> = {}, id = 'r_1', version = 1): LoadedRule => ({
  rule_id: id, tenant_id: 't1', version,
  def: { name: 'n', metric: 'count', event_type: 'order.failed', window: '1m', condition: { op: '>', value: 100, clear_value: 100 }, for_windows: 1, clear_windows: 1, cooldown_s: 0, action: { type: 'webhook', endpoint_id: 'e_x' }, severity: 'warning', ...over },
});

describe('Assembler (8b.3)', () => {
  it('sums sub-aggregates over src_partition; the highest version of each wins; late after retirement', () => {
    const a = new Assembler();
    expect(a.add(rec({ start: T0, cnt: 3, src_partition: 0, version: 6, is_final: false, kind: 'early' }), 0, 10n)).toBe('added');
    expect(a.add(rec({ start: T0, cnt: 5, src_partition: 1, version: 11 }), 1, 4n)).toBe('added');
    expect(a.add(rec({ start: T0, cnt: 4, src_partition: 0, version: 9 }), 0, 12n)).toBe('replaced'); // final of p0
    expect(a.add(rec({ start: T0, cnt: 3, src_partition: 0, version: 6 }), 0, 13n)).toBe('stale'); // replayed early
    expect(a.totals(seriesKey('t1', 'order.failed', '1m'), T0)?.cnt).toBe(9);
    expect(a.lowWater(0)).toBe(10n);
    expect(a.lowWater(1)).toBe(4n);
    expect(a.retire((_s, _st, end) => end <= T0 + MIN)).toBe(1);
    expect(a.lowWater(0)).toBeNull();
    expect(a.add(rec({ start: T0, cnt: 6, src_partition: 0, version: 13, kind: 'late_update' }), 0, 20n)).toBe('late');
    expect(a.openWindows).toBe(0);
  });

  it('bounded: beyond RULE_MAX_OPEN_WINDOWS new windows are refused (full)', () => {
    const a = new Assembler(2);
    expect(a.add(rec({ start: T0, cnt: 1 }), 0, 0n)).toBe('added');
    expect(a.add(rec({ start: T0 + MIN, cnt: 1 }), 0, 1n)).toBe('added');
    expect(a.add(rec({ start: T0 + 2 * MIN, cnt: 1 }), 0, 2n)).toBe('full');
    expect(a.add(rec({ start: T0, cnt: 2, version: 99 }), 0, 3n)).toBe('replaced'); // existing windows still update
  });
});

describe('Assembler with a salted tenant (S6-F7, step 7b)', () => {
  it('K partials of one window merge to the sum; min / max over partials; retire reports partials and merge lag', () => {
    const a = new Assembler();
    const parts = [
      { src_partition: 0, cnt: 4, min_value: 2, max_value: 9, emitted_at: 1_000 },
      { src_partition: 3, cnt: 1, min_value: 1, max_value: 1, emitted_at: 1_250 },
      { src_partition: 5, cnt: 7, min_value: 3, max_value: 12, emitted_at: 1_100 },
    ];
    parts.forEach((p, i) => a.add(rec({ start: T0, ...p, value_cnt: p.cnt, sum_value: p.cnt * 2 }), i, BigInt(i)));
    // an early version of a partial does not count for the merge lag; its final does
    a.add(rec({ start: T0, cnt: 2, src_partition: 6, version: 3, is_final: false, kind: 'early', emitted_at: 500 }), 0, 9n);
    a.add(rec({ start: T0, cnt: 2, src_partition: 6, version: 5, is_final: true, emitted_at: 1_400 }), 0, 10n);
    const t = a.totals(seriesKey('t1', 'order.failed', '1m'), T0)!;
    expect(t).toMatchObject({ cnt: 14, value_cnt: 14, sum_value: 26, min_value: 1, max_value: 12 });
    const retired: unknown[] = [];
    a.retire(() => true, (w) => retired.push(w));
    expect(retired).toEqual([{ series: seriesKey('t1', 'order.failed', '1m'), start: T0, partials: 4, mergeLagMs: 400 }]);
  });
});

describe('EvalWatermark (8b.3)', () => {
  it('min over partitions; a partition that has not delivered holds it; empty and idle partitions are ignored; monotonic', () => {
    const w = new EvalWatermark(1_000);
    w.assign(0, 0, false);
    w.assign(1, 0, false);
    w.assign(2, 0, true); // nothing to read
    w.seen(0, 500, 10);
    expect(w.value(10)).toBeNull(); // p1 may still deliver
    w.seen(1, 300, 20);
    expect(w.value(20)).toBe(300);
    w.seen(1, 900, 30);
    expect(w.value(30)).toBe(500);
    expect(w.value(1_200)).toBe(500); // p1 idle since 30 ... p0 since 10: both idle: hold
    w.seen(0, 2_000, 1_300);
    expect(w.value(1_300)).toBe(2_000); // p1 idle: ignored
    w.seen(1, 100, 1_400); // old watermark on p1: never goes back
    expect(w.value(1_400)).toBe(2_000);
  });
});

describe('Evaluator (8b.3, 8b.5)', () => {
  const series = seriesKey('t1', 'order.failed', '1m');
  const feed = (a: Assembler, counts: number[]) => counts.forEach((c, i) => a.add(rec({ start: T0 + i * MIN, cnt: c }), 0, BigInt(i)));

  it('walks every closed window once, starting at the earliest assembled one; empty windows for gaps', () => {
    const e = new Evaluator(5_000);
    e.upsert(rule({ for_windows: 2 }));
    const a = new Assembler();
    feed(a, [150, 150, 10]);
    // closed: window_end + 5 s <= wm. wm at T0 + 2m + 5s closes windows 0 and 1 only.
    const r1 = e.tick(a, T0 + 2 * MIN + 5_000);
    expect(r1.evaluated).toBe(2);
    expect(r1.transitions.map((t) => t.transition)).toEqual(['PENDING', 'FIRING']);
    expect(r1.writes).toHaveLength(1);
    e.commit(r1);
    a.retire(e.closedForRetire(T0 + 2 * MIN + 5_000));
    // nothing arrives for windows 3 and 4: they are empty windows (count 0) -> clears
    const r2 = e.tick(a, T0 + 5 * MIN + 5_000);
    expect(r2.evaluated).toBe(3);
    expect(r2.transitions.map((t) => t.transition)).toEqual(['RESOLVED']);
    e.commit(r2);
    // replaying the same tick: nothing (the cursor is past it)
    expect(e.tick(a, T0 + 5 * MIN + 5_000).evaluated).toBe(0);
  });

  it('a rule that never left OK writes nothing; a failed write (no commit) changes nothing', () => {
    const e = new Evaluator(0);
    e.upsert(rule());
    const a = new Assembler();
    feed(a, [1, 2, 3]);
    const r = e.tick(a, T0 + 3 * MIN);
    expect(r.evaluated).toBe(3);
    expect(r.writes).toEqual([]);
    const again = e.tick(a, T0 + 3 * MIN); // not committed: the same work again
    expect(again.evaluated).toBe(3);
  });

  it('absence: a series with no data at all fires once the watermark moves (driven by rules, not by aggregates)', () => {
    const e = new Evaluator(0);
    e.upsert(rule({ condition: { op: 'absent' }, for_windows: 2 }));
    const a = new Assembler(); // nothing for t1 at all; another tenant moves the watermark
    const r = e.tick(a, T0 + MIN);
    e.commit(r);
    expect(r.evaluated).toBe(1); // starts at the latest closed window
    const r2 = e.tick(a, T0 + 3 * MIN);
    expect(r2.transitions.map((t) => t.transition)).toEqual(['FIRING']);
  });

  it('a cursor far behind is capped at RULE_MAX_GAP_WINDOWS', () => {
    const e = new Evaluator(0, 10);
    e.upsert(rule());
    const a = new Assembler();
    feed(a, [1]);
    e.commit(e.tick(a, T0 + MIN));
    const r = e.tick(a, T0 + 101 * MIN);
    expect(r.evaluated).toBe(10);
    expect(r.gapSkipped).toBe(90);
  });

  it('rule disabled while FIRING: RESOLVED reason rule_disabled; series change: RESOLVED rule_changed, back to OK', () => {
    const e = new Evaluator(0);
    e.upsert(rule());
    const a = new Assembler();
    feed(a, [150]);
    const r = e.tick(a, T0 + MIN);
    e.commit(r);
    const d = e.remove('r_1');
    expect(d.transitions).toMatchObject([{ transition: 'RESOLVED', reason: 'rule_disabled', tenant_id: 't1', window_end: T0 + MIN }]);
    expect(d.writes[0].state.state).toBe('RESOLVED');

    const e2 = new Evaluator(0);
    e2.upsert(rule());
    e2.commit(e2.tick(a, T0 + MIN));
    expect(e2.upsert(rule({ condition: { op: '>', value: 200, clear_value: 200 } }, 'r_1', 2)).transitions).toEqual([]); // threshold only
    const c = e2.upsert(rule({ window: '1h' }, 'r_1', 3));
    expect(c.transitions).toMatchObject([{ transition: 'RESOLVED', changeReason: 'rule_changed' }]);
    expect(c.writes[0].state).toMatchObject({ state: 'RESOLVED', lastWindowStart: null });
    expect(e2.upsert(rule({ window: '1h' }, 'r_1', 3)).transitions).toEqual([]); // same version again: ignored
  });

  it('5m_s1m: windows every minute, closed at start + 5 m + grace', () => {
    const e = new Evaluator(5_000);
    e.upsert(rule({ window: '5m_s1m' }));
    const a = new Assembler();
    a.add(rec({ start: T0, cnt: 1, window: '5m_s1m', window_end: T0 + 5 * MIN }), 0, 0n);
    const r = e.tick(a, T0 + 7 * MIN + 5_000); // closed: starts T0, T0+1m, T0+2m
    expect(r.evaluated).toBe(3);
    void series;
  });
});

describe('partition ownership (Stage 7 step 6c)', () => {
  it('Assembler.dropPartitions forgets the series read from revoked partitions (windows and retired marker), keeps the rest', () => {
    const a = new Assembler();
    a.add(rec({ start: T0, cnt: 3 }), 2, 5n); // t1 on partition 2
    a.add(rec({ start: T0 + MIN, cnt: 3 }), 2, 6n);
    a.add(rec({ tenant_id: 't2', start: T0, cnt: 4 }), 4, 1n); // t2 on partition 4
    a.retire((_s, start) => start === T0);
    expect(a.openWindows).toBe(1); // t1's T0 and t2's T0 retired, t1's T0+MIN open
    expect(a.dropPartitions([2])).toBe(1);
    expect(a.openWindows).toBe(0);
    // t1's retired marker is gone: the next owner of partition 2 reading T0 again is not "late" here
    expect(a.add(rec({ start: T0, cnt: 3 }), 2, 5n)).toBe('added');
    // t2's marker kept: still late
    expect(a.add(rec({ tenant_id: 't2', start: T0, cnt: 9, version: 99 }), 4, 2n)).toBe('late');
    expect(a.lowWater(4)).toBeNull();
  });

  it('Evaluator.tick evaluates only the rules of owned tenants (an absence rule of another owner\'s tenant never fires here)', () => {
    const e = new Evaluator(0);
    const absent = (tenant: string, id: string): LoadedRule => ({ ...rule({ condition: { op: 'absent' } as never, for_windows: 1 }, id), tenant_id: tenant });
    e.upsert(absent('t1', 'r_t1'));
    e.upsert(absent('t2', 'r_t2'));
    const a = new Assembler();
    const wm = T0 + 3 * MIN;
    const mine = e.tick(a, wm, (t) => t === 't1');
    expect(new Set(mine.transitions.map((t) => t.rule_id))).toEqual(new Set(['r_t1']));
    expect([...mine.pending.keys()]).toEqual(['r_t1']);
    const all = e.tick(a, wm);
    expect(new Set(all.transitions.map((t) => t.rule_id))).toEqual(new Set(['r_t1', 'r_t2']));
  });
});

describe('EvalWatermark with ownership (step 6c)', () => {
  it('only the owned partitions move it; a gained partition behind the others rewinds it until it delivers', () => {
    const w = new EvalWatermark(60_000);
    w.seen(0, T0 + 10 * MIN, 0); // a batch delivered before the assignment completed
    expect(w.value(0, new Set())).toBeNull();
    w.assign(0, 0, false); // keeps what partition 0 saw
    w.assign(1, 0, false);
    expect(w.value(1, new Set([0, 1]))).toBeNull(); // 1 has not delivered: hold
    w.seen(1, T0 + 8 * MIN, 1);
    expect(w.value(2, new Set([0, 1]))).toBe(T0 + 8 * MIN);
    w.seen(1, T0 + 12 * MIN, 3);
    expect(w.value(4, new Set([0, 1]))).toBe(T0 + 10 * MIN);
    // partition 2 is gained, its saved offset far behind: rewind, hold until it delivers, then the minimum again
    w.assign(2, 5, false);
    w.rewind();
    expect(w.value(6, new Set([0, 1, 2]))).toBeNull();
    w.seen(2, T0 + 3 * MIN, 7);
    expect(w.value(8, new Set([0, 1, 2]))).toBe(T0 + 3 * MIN);
  });
});

describe('taking over a partition (step 6c)', () => {
  it('a rule without a cursor starts after the saved evaluation watermark (the previous owner evaluated up to it)', () => {
    const e = new Evaluator(0);
    e.upsert({ ...rule({ condition: { op: 'absent' } as never, for_windows: 2 }, 'r_abs'), tenant_id: 't1' });
    const a = new Assembler();
    // the previous owner evaluated every window up to T0 + 6m; their data is before the saved offset
    const res = e.tick(a, T0 + 7 * MIN, () => true, () => T0 + 6 * MIN);
    // only window 6 (closed at 7m) is new: one absent window, not two
    expect(res.evaluated).toBe(1);
    expect(res.transitions.map((t) => [t.transition, t.window_start])).toEqual([['PENDING', T0 + 6 * MIN]]);
    // without the floor (Stage 5 behaviour) it would start at the latest closed window too; with an older floor and
    // windows assembled, the earliest assembled window after the floor is where it starts
    const e2 = new Evaluator(0);
    e2.upsert(rule({}, 'r_thr'));
    const a2 = new Assembler();
    a2.add(rec({ start: T0 + 4 * MIN, cnt: 50 }), 0, 1n); // re-read partial of an already evaluated window
    a2.add(rec({ start: T0 + 6 * MIN, cnt: 150 }), 0, 2n);
    const r2 = e2.tick(a2, T0 + 7 * MIN, () => true, () => T0 + 5 * MIN);
    expect(new Set(r2.transitions.map((t) => t.window_start))).toEqual(new Set([T0 + 6 * MIN])); // PENDING + FIRING (for 1)
    expect(r2.evaluated).toBe(2); // windows 5 (empty) and 6, never the partial window 4
  });

  it('reset(only) reloads just the gained tenants\' rules; the others keep their in-memory cursors', () => {
    const e = new Evaluator(0);
    e.upsert({ ...rule({}, 'r_a'), tenant_id: 'ta' });
    e.upsert({ ...rule({}, 'r_b'), tenant_id: 'tb' });
    const a = new Assembler();
    const r = e.tick(a, T0 + 3 * MIN);
    e.commit(r);
    const before = e.snapshot().find((x) => x.rule_id === 'r_a')!.last_window_start;
    expect(before).not.toBeNull();
    e.reset(new Map(), (t) => t === 'tb');
    expect(e.snapshot().find((x) => x.rule_id === 'r_a')!.last_window_start).toBe(before);
    expect(e.snapshot().find((x) => x.rule_id === 'r_b')!.last_window_start).toBeNull();
  });
});
