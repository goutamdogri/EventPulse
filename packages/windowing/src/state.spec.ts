import { PartitionState } from './state.js';

const k = (type: string, window: string, start: number) => ({ tenantId: 't', type, window, windowStart: start });

describe('PartitionState', () => {
  it('upsert creates once, then returns the same entry', () => {
    const s = new PartitionState(2);
    const a = s.upsert(k('x', '1m', 0), 60_000)!;
    expect(s.upsert(k('x', '1m', 0), 60_000)).toBe(a);
    expect(a.id).toBe('t|x|1m|0|2');
    expect(s.size).toBe(1);
  });

  it('endingBy walks windows in end order and stops at t', () => {
    const s = new PartitionState(0);
    s.upsert(k('x', '1h', 0), 3_600_000);
    s.upsert(k('x', '1m', 120_000), 180_000);
    s.upsert(k('y', '1m', 0), 60_000);
    s.upsert(k('x', '1m', 0), 60_000);
    expect(s.minEnd).toBe(60_000);
    expect([...s.endingBy(180_000)].map((e) => [e.key.type, e.end])).toEqual([['y', 60_000], ['x', 60_000], ['x', 180_000]]);
    expect([...s.endingBy(59_999)]).toEqual([]);
  });

  it('delete keeps the end index and per-window counts consistent', () => {
    const s = new PartitionState(0);
    const a = s.upsert(k('x', '1m', 0), 60_000)!;
    s.upsert(k('y', '1m', 0), 60_000);
    s.upsert(k('x', '1m', 60_000), 120_000);
    expect(s.delete(a.id)).toBe(true);
    expect(s.delete(a.id)).toBe(false);
    expect(s.stats()).toMatchObject({ entries: 2, byWindow: { '1m': 2 } });
    s.delete(s.upsert(k('y', '1m', 0), 60_000)!.id);
    expect(s.minEnd).toBe(120_000);
  });

  it('maxKeys: a new key beyond the bound is refused, existing keys still returned', () => {
    const s = new PartitionState(0, 2);
    const a = s.upsert(k('x', '1m', 0), 60_000)!;
    s.upsert(k('y', '1m', 0), 60_000);
    expect(s.upsert(k('z', '1m', 0), 60_000)).toBeNull();
    expect(s.upsert(k('x', '1m', 0), 60_000)).toBe(a);
    expect(s.size).toBe(2);
  });

  it('stats: entries, per window, a byte estimate that grows with keys', () => {
    const s = new PartitionState(0);
    s.upsert(k('x', '1m', 0), 60_000);
    s.upsert(k('x', '1h', 0), 3_600_000);
    const st = s.stats();
    expect(st).toMatchObject({ entries: 2, byWindow: { '1m': 1, '1h': 1 } });
    expect(st.bytesEstimate).toBeGreaterThan(700);
    s.clear();
    expect(s.stats()).toEqual({ entries: 0, byWindow: {}, bytesEstimate: 0 });
  });
});
