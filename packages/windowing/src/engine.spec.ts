import { WindowEngine, mergeAcrossPartitions } from './engine.js';
import { parseWindowSpecs } from './windows.js';

const specs = parseWindowSpecs();
const ev = (iso: string, value: number | null, o: Partial<{ tenantId: string; type: string }> = {}) => ({
  tenantId: o.tenantId ?? 't',
  eventId: `${iso}-${value}`,
  type: o.type ?? 'x',
  occurredAtMs: Date.parse(iso),
  receivedAtMs: Date.parse(iso) + 500,
  value: value ?? 0,
  hasValue: value !== null,
});

describe('WindowEngine', () => {
  it('one event lands in 1 + 1 + 5 windows', () => {
    const e = new WindowEngine(0, specs);
    expect(e.onEvent(ev('2026-11-28T10:07:30Z', 2))).toMatchObject({ assigned: 7, beyondWindows: [], stateLimitWindows: [] });
    expect(e.state.stats().byWindow).toEqual({ '1m': 1, '1h': 1, '5m_s1m': 5 });
  });

  it('snapshot: aggregates per window, sorted, filterable', () => {
    const e = new WindowEngine(1, specs);
    e.onEvent(ev('2026-11-28T10:07:10Z', 2));
    e.onEvent(ev('2026-11-28T10:07:50Z', null));
    e.onEvent(ev('2026-11-28T10:08:00Z', 5));
    const m = e.snapshot({ window: '1m' });
    expect(m.map((r) => [new Date(r.windowStart).toISOString().slice(11, 16), r.cnt, r.valueCnt, r.sum, r.min, r.max, r.srcPartition])).toEqual([
      ['10:07', 2, 1, 2, 2, 2, 1],
      ['10:08', 1, 1, 5, 5, 5, 1],
    ]);
    expect(e.snapshot({ window: '1h' })[0]).toMatchObject({ cnt: 3, valueCnt: 2, sum: 7, min: 2, max: 5, windowEnd: Date.parse('2026-11-28T11:00:00Z') });
    expect(e.snapshot({ tenantId: 'other' })).toEqual([]);
  });

  it('maxKeys: events needing a new key are counted as rejected; existing keys are still updated', () => {
    const e = new WindowEngine(0, [specs[0]], { maxKeys: 2 });
    e.onEvent(ev('2026-11-28T10:07:00Z', 1, { type: 'a' }));
    e.onEvent(ev('2026-11-28T10:07:00Z', 1, { type: 'b' }));
    expect(e.onEvent(ev('2026-11-28T10:07:00Z', 1, { type: 'c' }))).toMatchObject({ assigned: 0, stateLimitWindows: ['1m'] });
    expect(e.onEvent(ev('2026-11-28T10:07:30Z', 4, { type: 'a' }))).toMatchObject({ assigned: 1, stateLimitWindows: [] });
    expect(e.stats()).toMatchObject({ entries: 2, events: 4, rejectedEvents: 1 });
    expect(e.snapshot({ type: 'a' })[0]).toMatchObject({ cnt: 2, sum: 5 });
  });

  it('mergeAcrossPartitions sums counts and sums, min of mins, max of maxes, null-aware', () => {
    const a = new WindowEngine(0, [specs[0]]);
    const b = new WindowEngine(1, [specs[0]]);
    a.onEvent(ev('2026-11-28T10:07:00Z', 3));
    b.onEvent(ev('2026-11-28T10:07:05Z', -1));
    b.onEvent(ev('2026-11-28T10:07:06Z', null));
    const [m] = mergeAcrossPartitions([...a.snapshot(), ...b.snapshot()]);
    expect(m).toMatchObject({ cnt: 3, valueCnt: 2, sum: 2, min: -1, max: 3, srcPartition: -1 });
  });
});
