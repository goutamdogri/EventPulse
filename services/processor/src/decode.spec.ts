import { encodeEvent } from '@eventpulse/kafka-config';
import { decodeRecord } from './decode.js';

const msg = (payload: Record<string, unknown>, occurred = '2026-11-28T10:07:30.250+05:30') => {
  const e = encodeEvent({
    tenantId: 'acme',
    event: { event_id: 'A1B2C3D4-0000-4000-8000-000000000001', type: 'click', occurred_at: occurred, schema_version: 1, payload },
    receivedAt: new Date('2026-11-28T04:37:31.000Z'),
    requestId: 'r',
    keyMode: 'tenant',
  });
  return { partition: 2, offset: '9', key: e.key, value: e.value, headers: e.headers };
};

describe('decodeRecord', () => {
  it('maps a record to an engine event: UTC ms times, lower-case id, the numeric value', () => {
    expect(decodeRecord(msg({ value: 4.5 }), { acceptJson: true }, ['value'])).toMatchObject({
      ok: true,
      event: { tenantId: 'acme', eventId: 'a1b2c3d4-0000-4000-8000-000000000001', type: 'click', occurredAtMs: Date.parse('2026-11-28T04:37:30.250Z'), receivedAtMs: Date.parse('2026-11-28T04:37:31.000Z'), value: 4.5, hasValue: true },
    });
  });

  it('no numeric value: counted, hasValue false', () => {
    const r = decodeRecord(msg({ value: 'x' }), { acceptJson: true }, ['value']);
    expect(r.ok && [r.event.value, r.event.hasValue]).toEqual([0, false]);
  });

  it('an undecodable record becomes a dead letter (never throws)', () => {
    const r = decodeRecord({ partition: 0, offset: '1', key: null, value: Buffer.from('{nope'), headers: {} }, { acceptJson: true }, ['value']);
    expect(r.ok).toBe(false);
    expect(!r.ok && [r.letter.errorClass, r.letter.errorCode, r.letter.raw.offset]).toEqual(['PERMANENT_PARSE', 'invalid_json', '1']);
  });
});

// S6-F7 (step 7a) key audit: a salted record (key tenant:bucket) is decoded with the tenant from the envelope.
describe('decodeRecord with a salted key', () => {
  it('the tenant comes from the envelope, never from the key', () => {
    const e = encodeEvent({
      tenantId: 'acme',
      event: { event_id: 'A1B2C3D4-0000-4000-8000-000000000001', type: 'click', occurred_at: '2026-11-28T04:37:30.250Z', schema_version: 1, payload: { value: 1 } },
      receivedAt: new Date('2026-11-28T04:37:31.000Z'),
      requestId: 'r',
      keyMode: 'tenant',
      saltBuckets: 8,
    });
    expect(e.key).toMatch(/^acme:[0-7]$/);
    const r = decodeRecord({ partition: 5, offset: '1', key: e.key, value: e.value, headers: e.headers }, { acceptJson: true }, ['value']);
    expect(r.ok && r.event.tenantId).toBe('acme');
    // a key that disagrees with the envelope changes nothing
    const lying = decodeRecord({ partition: 5, offset: '2', key: Buffer.from('other:3'), value: e.value, headers: e.headers }, { acceptJson: true }, ['value']);
    expect(lying.ok && lying.event.tenantId).toBe('acme');
  });
});
