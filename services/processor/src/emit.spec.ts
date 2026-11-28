import { toMessage } from './emit.js';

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
