import type { InsertOptions, InsertOutcome } from '@eventpulse/clickhouse';
import { RecordSerde, latestSchema } from '@eventpulse/schema';
import type { RawMessage } from '@eventpulse/sink-common';
import { BatchWriter } from '../raw/writer.js';
import { DEFAULT_AGG_TABLES, aggDecoder, parseAggTables, toAggRow } from './decoder.js';
import type { AggRow, AggregateRecordV1 } from './decoder.js';

const T = Date.parse('2026-11-28T00:00:00.000Z');
const rec = (o: Partial<AggregateRecordV1> = {}): AggregateRecordV1 => ({
  tenant_id: 'acme', type: 'click', window: '1m', window_start: T, window_end: T + 60_000, src_partition: 3, cnt: 4, value_cnt: 2, sum_value: 7.5, min_value: 1, max_value: 6.5,
  max_received_at: T + 59_500, contributions: 4, version: 9, is_final: true, kind: 'final', watermark_ms: T + 60_000, emitted_at: T + 61_000, processor_id: 'processor-1', ...o,
});

const serde = new RecordSerde<AggregateRecordV1>(undefined, { subject: 'aggregates.out-value', schema: latestSchema('aggregates.out-value').parsed });
serde.useWriterId(9);
let off = 0;
const msg = (r: AggregateRecordV1): RawMessage => ({ partition: 0, offset: String(off++), key: 'k', value: serde.encode(r), headers: {} });

describe('agg role decoder', () => {
  it('Avro aggregates.out record -> the row of its window table (seconds for window_start, ms elsewhere)', () => {
    const d = aggDecoder(serde, DEFAULT_AGG_TABLES).decode(msg(rec()));
    expect(d.ok && d.table).toBe('agg_1m');
    expect(d.ok && d.row).toEqual({
      tenant_id: 'acme', type: 'click', window_start: '2026-11-28 00:00:00', src_partition: 3, cnt: 4, value_cnt: 2, sum_value: 7.5, min_value: 1, max_value: 6.5,
      max_received_at: '2026-11-28 00:00:59.500', contributions: 4, is_final: 1, kind: 'final', version: 9, watermark_ms: T + 60_000, processor_id: 'processor-1', emitted_at: '2026-11-28 00:01:01.000',
    });
    expect(toAggRow(rec({ min_value: null, max_value: null, watermark_ms: null })).min_value).toBeNull();
  });

  it('a window without a table, or a non-Avro value: dead letters', () => {
    const dec = aggDecoder(serde, DEFAULT_AGG_TABLES);
    const a = dec.decode(msg(rec({ window: '15m' })));
    const b = dec.decode({ partition: 0, offset: '1', key: null, value: Buffer.from('{}'), headers: {} });
    expect([!a.ok && a.letter.errorCode, !b.ok && b.letter.errorCode]).toEqual(['unknown_window', 'not_avro']);
  });

  it("the processor's watermark punctuation: skipped (no row, no dead letter)", () => {
    const d = aggDecoder(serde, DEFAULT_AGG_TABLES).decode(msg(rec({ kind: 'watermark', tenant_id: '', type: '', window: '', window_start: 0, window_end: 0, src_partition: -1, cnt: 0, value_cnt: 0, sum_value: 0, min_value: null, max_value: null, max_received_at: null, contributions: 0, version: 0, is_final: false })));
    expect(d).toEqual({ ok: false, skip: true });
  });

  it('AGG_TABLES: window=table pairs, identifiers checked', () => {
    expect(parseAggTables(undefined)).toEqual(DEFAULT_AGG_TABLES);
    expect(parseAggTables('1m=t_1m')).toEqual({ '1m': 't_1m' });
    expect(() => parseAggTables('1m=bad name')).toThrow();
    expect(() => parseAggTables('1m')).toThrow(/window=table/);
  });
});

describe('routed batch (one insert per table, token suffixed by the table)', () => {
  class FakeCh {
    calls: { table: string; rows: AggRow[]; token?: string }[] = [];
    async insertBatch(table: string, rows: readonly object[], opts: InsertOptions = {}): Promise<InsertOutcome> {
      this.calls.push({ table, rows: rows as AggRow[], token: opts.dedupToken });
      return { rows: rows.length } as InsertOutcome;
    }
  }

  it('splits a mixed batch per table, sorted by table name, and reports every insert', async () => {
    const ch = new FakeCh();
    const seen: string[] = [];
    const w = new BatchWriter<AggRow>({ ch, table: 'agg_1m', decoder: aggDecoder(serde, DEFAULT_AGG_TABLES), onInserted: (t, rows) => seen.push(`${t}:${rows.length}`) });
    const res = await w.write([msg(rec({ window: '1h' })), msg(rec()), msg(rec({ window: '5m_s1m' })), msg(rec({ version: 11 }))], 'aggregates.out@id:0:10-13');
    expect(ch.calls.map((c) => [c.table, c.rows.length, c.token])).toEqual([
      ['agg_1h', 1, 'aggregates.out@id:0:10-13#agg_1h'],
      ['agg_1m', 2, 'aggregates.out@id:0:10-13#agg_1m'],
      ['agg_5m_s1m', 1, 'aggregates.out@id:0:10-13#agg_5m_s1m'],
    ]);
    expect([res.rows, res.inserts]).toEqual([4, 3]);
    expect(seen).toEqual(['agg_1h:1', 'agg_1m:2', 'agg_5m_s1m:1']);
  });
});
