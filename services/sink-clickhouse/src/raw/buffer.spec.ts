import { PartitionBuffer, dedupToken } from './buffer.js';

const rec = (offset: number, at = 0, bytes = 10) => ({ offset: String(offset), at, bytes, item: offset });
const limits = { maxRows: 3, maxBytes: 1000, flushIntervalMs: 1000 };

describe('PartitionBuffer', () => {
  it('flush is due on rows, bytes or time, size first', () => {
    const b = new PartitionBuffer<number>(limits);
    expect(b.due(0)).toBeNull();
    b.push(rec(0, 0));
    expect(b.due(999)).toBeNull();
    expect(b.due(1000)).toBe('time');
    b.push(rec(1, 0));
    b.push(rec(2, 0));
    expect(b.due(5000)).toBe('rows');
    const big = new PartitionBuffer<number>({ ...limits, maxBytes: 25 });
    big.push(rec(0, 0, 20));
    expect(big.due(0)).toBeNull();
    big.push(rec(1, 0, 20));
    expect(big.due(0)).toBe('bytes');
  });

  it('a batch is the first maxRows records; the token names its offset range', () => {
    const b = new PartitionBuffer<number>(limits);
    for (const o of [10, 11, 12, 13, 14]) b.push(rec(o));
    const batch = b.peek()!;
    expect(batch.records.map((r) => r.item)).toEqual([10, 11, 12]);
    expect(batch).toMatchObject({ firstOffset: '10', lastOffset: '12', nextOffset: '13', bytes: 30 });
    expect(dedupToken('events.raw@VSLqjsDBTpmTP4vg9EpMhw', 4, batch)).toBe('events.raw@VSLqjsDBTpmTP4vg9EpMhw:4:10-12');
    b.take(batch);
    expect(b.size).toBe(2);
    expect(b.bytes).toBe(20);
    expect(b.peek()).toMatchObject({ firstOffset: '13', lastOffset: '14', nextOffset: '15' });
  });

  it('the same backlog is cut into the same batches whatever the fetch sizes (dedup tokens match after a restart)', () => {
    const cut = (chunks: number[][]) => {
      const b = new PartitionBuffer<number>(limits);
      const tokens: string[] = [];
      for (const c of chunks) {
        for (const o of c) b.push(rec(o));
        while (b.due(0) === 'rows') {
          const x = b.peek()!;
          tokens.push(dedupToken('t', 0, x));
          b.take(x);
        }
      }
      return tokens;
    };
    expect(cut([[0, 1, 2, 3, 4, 5, 6, 7, 8]])).toEqual(cut([[0], [1, 2, 3, 4], [5, 6], [7, 8]]));
  });

  it('the bytes limit cuts a batch early but always takes at least one record', () => {
    const b = new PartitionBuffer<number>({ maxRows: 100, maxBytes: 25, flushIntervalMs: 1000 });
    b.push(rec(0, 0, 50));
    b.push(rec(1, 0, 5));
    expect(b.peek()!.records).toHaveLength(1);
  });

  it('offsets must increase, and only the head batch can be taken', () => {
    const b = new PartitionBuffer<number>(limits);
    b.push(rec(5));
    expect(() => b.push(rec(5))).toThrow();
    const x = b.peek()!;
    b.take(x);
    expect(() => b.take(x)).toThrow();
  });

  it('offsets are compared as integers, not strings', () => {
    const b = new PartitionBuffer<number>(limits);
    b.push(rec(9));
    b.push(rec(10));
    expect(b.peek()!.lastOffset).toBe('10');
  });
});
