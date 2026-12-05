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
