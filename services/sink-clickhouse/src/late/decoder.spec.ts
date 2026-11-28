import { RecordSerde, latestSchema } from '@eventpulse/schema';
import { lateDecoder, toLateRow } from './decoder.js';
import type { LateRecord } from './decoder.js';

const rec: LateRecord = {
  event_id: 'A1B2C3D4-0000-4000-8000-000000000001', tenant_id: 'acme', type: 'click', occurred_at: Date.parse('2026-11-28T00:06:50.000Z'), received_at: Date.parse('2026-11-28T00:06:51.000Z'),
  schema_version: 1, payload_json: '{"value":3}', value: 3, has_value: true, watermark_ms: Date.parse('2026-11-28T00:09:50.000Z'), lateness_ms: 180_000,
  rejected_windows: ['1m', '5m_s1m'], reason: 'beyond_lateness', possible_duplicate: true, processor_id: 'processor-1', src_topic: 'events.raw', src_partition: 2, src_offset: 41, emitted_at: Date.parse('2026-11-28T10:00:00.000Z'),
};

describe('late role decoder', () => {
  const serde = new RecordSerde<LateRecord>(undefined, { subject: 'events.late-value', schema: latestSchema('events.late-value').parsed });
  serde.useWriterId(7);

  it('Avro events.late record -> late_events row (UTC times, lower-case id)', () => {
    const d = lateDecoder(serde).decode({ partition: 0, offset: '5', key: 'acme|x', value: serde.encode(rec), headers: {} });
    expect(d.ok).toBe(true);
    if (!d.ok) return;
    expect(d.row).toEqual({
      tenant_id: 'acme', event_id: 'a1b2c3d4-0000-4000-8000-000000000001', type: 'click', occurred_at: '2026-11-28 00:06:50.000', received_at: '2026-11-28 00:06:51.000',
      schema_version: 1, value: 3, has_value: 1, payload: '{"value":3}', watermark_at: '2026-11-28 00:09:50.000', lateness_ms: 180_000, rejected_windows: ['1m', '5m_s1m'],
      reason: 'beyond_lateness', possible_duplicate: 1, processor_id: 'processor-1', src_topic: 'events.raw', src_partition: 2, src_offset: 41, emitted_at: '2026-11-28 10:00:00.000',
    });
    expect(toLateRow(rec).has_value).toBe(1);
  });

  it('not Avro, empty: dead letters, never a throw', () => {
    const dec = lateDecoder(serde);
    const a = dec.decode({ partition: 0, offset: '1', key: null, value: Buffer.from('{json}'), headers: {} });
    const b = dec.decode({ partition: 0, offset: '2', key: null, value: null, headers: {} });
    expect([!a.ok && a.letter.errorCode, !b.ok && b.letter.errorCode]).toEqual(['not_avro', 'empty_value']);
  });
});
