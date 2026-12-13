import { SUBJECT_AGGREGATES_OUT } from '@eventpulse/schema';
import { aggregateSerde, toMessage, watermarkMessage } from './emit.js';

describe('aggregate message', () => {
  it('maps a built record to the aggregates.out field names, null min / max kept', () => {
    const r = {
      id: 'acme|click|1m|1764288000000|3', tenantId: 'acme', type: 'click', window: '1m', windowStart: 1764288000000, windowEnd: 1764288060000, srcPartition: 3,
      cnt: 2, valueCnt: 0, sum: 0, min: null, max: null, maxReceivedAt: 1764288001000, contributions: 2, version: 5, isFinal: true, kind: 'final' as const, watermarkMs: 1764288060000, dirtySince: 9,
    };
    expect(toMessage(r, 'processor-1', 42)).toEqual({
      tenant_id: 'acme', type: 'click', window: '1m', window_start: 1764288000000, window_end: 1764288060000, src_partition: 3, cnt: 2, value_cnt: 0, sum_value: 0,
      min_value: null, max_value: null, max_received_at: 1764288001000, contributions: 2, version: 5, is_final: true, kind: 'final', watermark_ms: 1764288060000, emitted_at: 42, processor_id: 'processor-1',
    });
  });
});

describe('the stamped watermark (S6-F7, step 7b)', () => {
  const r = {
    id: 'acme|click|1m|1764288000000|3', tenantId: 'acme', type: 'click', window: '1m', windowStart: 1764288000000, windowEnd: 1764288060000, srcPartition: 3,
    cnt: 2, valueCnt: 0, sum: 0, min: null, max: null, maxReceivedAt: 1764288001000, contributions: 2, version: 5, isFinal: true, kind: 'final' as const, watermarkMs: 1764288060000, dirtySince: 9,
  };
  it('the published watermark replaces the build-time one; null is kept; undefined keeps the record\'s own', () => {
    expect(toMessage(r, 'p', 1, 1764287000000).watermark_ms).toBe(1764287000000);
    expect(toMessage(r, 'p', 1, null).watermark_ms).toBeNull();
    expect(toMessage(r, 'p', 1).watermark_ms).toBe(1764288060000);
  });
});

describe('aggregates.out-value Avro contract', () => {
  const serde = aggregateSerde(undefined, SUBJECT_AGGREGATES_OUT);
  serde.useWriterId(1);
  const base = {
    id: 'a\\|b|click|1m|1764288000000|0', tenantId: 'a|b', type: 'click', window: '1m', windowStart: 1764288000000, windowEnd: 1764288060000, srcPartition: 0,
    cnt: 3, valueCnt: 2, sum: 1.5, min: -2, max: 3.5, maxReceivedAt: 1764288001000, contributions: 3, version: 7, isFinal: true, kind: 'late_update' as const, watermarkMs: null, dirtySince: 0,
  };

  it('a watermark punctuation record is a valid aggregates.out-value (empty fields, kind watermark)', async () => {
    const m = watermarkMessage(1764288060000, 'p1', 99);
    const buf = serde.encode(m);
    await serde.prefetch([buf]);
    expect(serde.decode(buf)).toEqual(m);
    expect(m).toMatchObject({ kind: 'watermark', tenant_id: '', window: '', watermark_ms: 1764288060000, processor_id: 'p1' });
  });

  it('round trips every field (nullable min / max / watermark included)', async () => {
    for (const r of [base, { ...base, min: null, max: null, maxReceivedAt: null, kind: 'early' as const, isFinal: false, version: 6 }]) {
      const m = toMessage(r, 'p1', 99);
      const buf = serde.encode(m);
      await serde.prefetch([buf]);
      expect(serde.decode(buf)).toEqual(m);
    }
  });

  it('rejects a value that does not fit the contract', () => {
    expect(() => serde.encode({ ...toMessage(base, 'p1', 1), cnt: 'x' } as any)).toThrow(/does not fit/);
  });
});

describe('placement on aggregates.out (step 6c)', () => {
  it('tenant: an explicit partition = Kafka\'s murmur2 of the tenant, the same for every window of the tenant, plus the header', async () => {
    const { tenantPartition } = await import('@eventpulse/kafka-config');
    const { placement } = await import('./emit.js');
    const a = placement({ tenantId: 'acme' }, 'tenant', 6);
    expect(a.partition).toBe(tenantPartition('acme', 6));
    expect(a.headers).toEqual({ 'ep-agg-partitioning': 'tenant' });
    const ps = new Set(['acme', 'acme', 'acme'].map((t) => placement({ tenantId: t }, 'tenant', 6).partition));
    expect(ps.size).toBe(1);
  });
  it('key: no explicit partition (the client hashes the window key), no header', async () => {
    const { placement } = await import('./emit.js');
    expect(placement({ tenantId: 'acme' }, 'key', 6)).toEqual({ headers: {} });
  });
});
