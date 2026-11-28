import { parseValuePath } from '@eventpulse/windowing';
import type { EventRow } from '@eventpulse/sink-common';
import { toRawRow } from './row.js';

const row = (o: Partial<EventRow> = {}): EventRow => ({
  event_id: 'A1B2C3D4-0000-4000-8000-000000000001',
  tenant_id: 'tenant_a',
  type: 'page.view',
  occurred_at: '2026-11-28T10:00:00.250+05:30',
  schema_version: 1,
  payload: '{"value":4.5,"x":"y"}',
  payload_obj: { value: 4.5, x: 'y' },
  received_at: '2026-11-28T04:30:01.000Z',
  content_hash: Buffer.alloc(0),
  partition: 3,
  offset: '42',
  ...o,
});

describe('toRawRow', () => {
  it('maps a parsed event to an events_raw row, times in UTC', () => {
    expect(toRawRow(row(), parseValuePath('value'))).toEqual({
      tenant_id: 'tenant_a',
      event_id: 'a1b2c3d4-0000-4000-8000-000000000001',
      type: 'page.view',
      occurred_at: '2026-11-28 04:30:00.250',
      received_at: '2026-11-28 04:30:01.000',
      schema_version: 1,
      value: 4.5,
      has_value: 1,
      source: null,
      payload: '{"value":4.5,"x":"y"}',
      kafka_partition: 3,
      kafka_offset: '42',
    });
  });

  it('a missing or non-numeric value field: value 0, has_value 0', () => {
    const r = toRawRow(row({ payload: '{"value":"4"}', payload_obj: { value: '4' } }), parseValuePath('value'));
    expect([r.value, r.has_value]).toEqual([0, 0]);
  });

  it('uses the configured path and falls back to parsing the payload text', () => {
    const r = toRawRow(row({ payload: '{"m":{"ms":7}}', payload_obj: undefined }), parseValuePath('m.ms'));
    expect([r.value, r.has_value]).toEqual([7, 1]);
  });

  it('keeps the Avro v2 source', () => {
    expect(toRawRow(row({ source: 'sdk-js' }), parseValuePath('value')).source).toBe('sdk-js');
  });
});
