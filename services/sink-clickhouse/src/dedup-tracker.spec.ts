import type { Ch } from '@eventpulse/clickhouse';
import { DedupTracker } from './dedup-tracker.js';
import { SinkMetrics } from './metrics.js';

function tracker(hits: string[][]) {
  let call = 0;
  const ch = { query: async () => (hits[call++] ?? hits.at(-1)!).map((query_id) => ({ query_id })) } as unknown as Ch;
  return new DedupTracker(ch, new SinkMetrics(), 'raw', 0);
}

describe('DedupTracker', () => {
  it('counts each dropped insert once, with the rows this process sent in it (not the view rows)', async () => {
    const t = tracker([]);
    const a = t.nextQueryId(500);
    const b = t.nextQueryId(300);
    t.nextQueryId(200);
    (t as any).ch = { query: async () => [{ query_id: a }] };
    await t.poll();
    expect(t.totals).toEqual({ blocks: 1, rows: 500 });
    (t as any).ch = { query: async () => [{ query_id: a }, { query_id: b }] };
    await t.poll(); // a is not counted twice
    expect(t.totals).toEqual({ blocks: 2, rows: 800 });
  });

  it('query ids carry the per-process prefix', () => {
    const t = tracker([[]]);
    expect(t.nextQueryId(1)).toMatch(new RegExp(`^${t.prefix}-1$`));
    expect(t.prefix).toMatch(/^sink-clickhouse-raw-[0-9a-f]{8}$/);
  });

  it('a ClickHouse error is ignored (next poll retries)', async () => {
    const t = tracker([]);
    (t as any).ch = { query: async () => { throw new Error('down'); } };
    await expect(t.poll()).resolves.toBeUndefined();
    expect(t.totals).toEqual({ blocks: 0, rows: 0 });
  });
});
