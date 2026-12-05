// S6-F7 (step 7a): hot-tenant salting at the producer.
import { randomUUID } from 'node:crypto';
import { murmur3 } from '@eventpulse/hashring';
import { encodeEvent, saltBucket, saltedKey } from './envelope.js';
import { HEADER_BUCKET, HEADER_SALT } from './topics.js';

const event = (id = randomUUID()) => ({ event_id: id, type: 'order.created', occurred_at: '2026-11-12T10:00:00Z', schema_version: 1, payload: {} });
const receivedAt = new Date('2026-12-05T10:00:00.000Z');

describe('saltBucket', () => {
  it('is stable: the same event_id always gets the same bucket, whatever its case', () => {
    const id = '6F1C2B1E-8A43-4C0E-9D2F-0A1B2C3D4E5F';
    for (const k of [2, 4, 8, 16, 32]) {
      const b = saltBucket(id, k);
      expect(saltBucket(id, k)).toBe(b);
      expect(saltBucket(id.toLowerCase(), k)).toBe(b);
      expect(b).toBe(murmur3(id.toLowerCase()) % k); // the ring's murmur3 (packages/hashring)
      expect(b).toBeGreaterThanOrEqual(0);
      expect(b).toBeLessThan(k);
    }
  });

  it('is uniform: 64k random event ids over K buckets, every bucket within 5 standard deviations of the mean', () => {
    // a fixed bound (the first version had 5 %) fails by chance with 32 buckets: ~2.2 sigma per bucket there. For a
    // uniform hash a bucket's count is ~binomial(total, 1/k): 5 sigma is never reached by chance, a skew still is
    for (const k of [4, 8, 16, 32]) {
      const n = new Array<number>(k).fill(0);
      const total = 65_536;
      for (let i = 0; i < total; i++) n[saltBucket(randomUUID(), k)]++;
      const mean = total / k;
      const sigma = Math.sqrt(total * (1 / k) * (1 - 1 / k));
      for (const c of n) expect(Math.abs(c - mean)).toBeLessThan(5 * sigma);
    }
  });

  it('K = 1 is bucket 0; K must be a positive integer', () => {
    expect(saltBucket(randomUUID(), 1)).toBe(0);
    expect(() => saltBucket('x', 0)).toThrow(RangeError);
    expect(() => saltBucket('x', 2.5)).toThrow(RangeError);
  });
});

describe('encodeEvent with salting', () => {
  it('a salted tenant is keyed tenant:bucket with ep-salt and ep-bucket headers', () => {
    const e = event();
    const r = encodeEvent({ tenantId: 'hot_t', event: e, receivedAt, requestId: 'r', keyMode: 'tenant', saltBuckets: 8 });
    const b = saltBucket(e.event_id, 8);
    expect(r.key).toBe(`hot_t:${b}`);
    expect(r.headers[HEADER_SALT]).toBe('8');
    expect(r.headers[HEADER_BUCKET]).toBe(String(b));
    // the tenant is in the envelope, untouched
    expect(JSON.parse(r.value.toString()).tenant_id).toBe('hot_t');
    // size accounting includes the new headers and the longer key
    const headerBytes = Object.entries(r.headers).reduce((a, [k, v]) => a + k.length + v.length, 0);
    expect(r.sizeBytes).toBe(r.key.length + r.value.length + headerBytes);
  });

  it('K = 1 keeps the unsalted key (headers set: salt 1, bucket 0)', () => {
    const r = encodeEvent({ tenantId: 'hot_t', event: event(), receivedAt, requestId: 'r', keyMode: 'tenant', saltBuckets: 1 });
    expect(r.key).toBe('hot_t');
    expect(r.headers[HEADER_SALT]).toBe('1');
    expect(r.headers[HEADER_BUCKET]).toBe('0');
    expect(saltedKey('hot_t', 1, 0)).toBe('hot_t');
  });

  it('a tenant not in the hot list (0 / absent) keeps the plain key and no salt headers', () => {
    for (const saltBuckets of [0, undefined]) {
      const r = encodeEvent({ tenantId: 't', event: event(), receivedAt, requestId: 'r', keyMode: 'tenant', saltBuckets });
      expect(r.key).toBe('t');
      expect(r.headers[HEADER_SALT]).toBeUndefined();
      expect(r.headers[HEADER_BUCKET]).toBeUndefined();
    }
  });

  it('KAFKA_KEY_MODE=event: salting does not apply (already spread by event_id)', () => {
    const e = event();
    const r = encodeEvent({ tenantId: 'hot_t', event: e, receivedAt, requestId: 'r', keyMode: 'event', saltBuckets: 8 });
    expect(r.key).toBe(e.event_id);
    expect(r.headers[HEADER_SALT]).toBeUndefined();
  });

  it('a retry of the same event (same event_id) gets the same key, so the same partition', () => {
    const e = event();
    const a = encodeEvent({ tenantId: 'hot_t', event: e, receivedAt, requestId: 'r1', keyMode: 'tenant', saltBuckets: 16 });
    const b = encodeEvent({ tenantId: 'hot_t', event: { ...e, event_id: e.event_id.toUpperCase() }, receivedAt: new Date(), requestId: 'r2', keyMode: 'tenant', saltBuckets: 16 });
    expect(b.key).toBe(a.key);
  });
});
