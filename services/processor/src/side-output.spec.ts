import { buildLateRecord, lateKey, latenessBucket } from './side-output.js';

const event = { tenantId: 'acme', eventId: 'a1b2c3d4-0000-4000-8000-000000000001', type: 'click', occurredAtMs: 1_000, receivedAtMs: 2_000, value: 3, hasValue: true };
const row: any = { schema_version: 1, payload: '{"value":3}', partition: 4, offset: '77' };
const base = { event, row, watermark: 181_000, beyondWindows: [] as string[], stateLimitWindows: [] as string[], partitionWasIdle: false, processorId: 'p1', srcTopic: 'events.raw', emittedAt: 5_000 };

describe('buildLateRecord', () => {
  it('null when every window counted the event', () => {
    expect(buildLateRecord(base)).toBeNull();
  });

  it('beyond the lateness: the record lists the rejecting specs, the lateness and where it came from', () => {
    expect(buildLateRecord({ ...base, beyondWindows: ['1m', '5m_s1m'] })).toEqual({
      event_id: event.eventId, tenant_id: 'acme', type: 'click', occurred_at: 1_000, received_at: 2_000, schema_version: 1, payload_json: '{"value":3}',
      value: 3, has_value: true, watermark_ms: 181_000, lateness_ms: 180_000, rejected_windows: ['1m', '5m_s1m'], reason: 'beyond_lateness', possible_duplicate: false,
      processor_id: 'p1', src_topic: 'events.raw', src_partition: 4, src_offset: 77, emitted_at: 5_000,
    });
  });

  it('reasons: late_after_idle when the partition had been idle; state_limit when only the key bound rejected it', () => {
    expect(buildLateRecord({ ...base, beyondWindows: ['1m'], partitionWasIdle: true })!.reason).toBe('late_after_idle');
    expect(buildLateRecord({ ...base, stateLimitWindows: ['1h'] })!.reason).toBe('state_limit');
    expect(buildLateRecord({ ...base, beyondWindows: ['1m'], stateLimitWindows: ['1m', '1h'] })).toMatchObject({ reason: 'beyond_lateness', rejected_windows: ['1m', '1h'] });
  });

  it('possible_duplicate (S4-F6): set when the event is past the dedup horizon, false otherwise', () => {
    expect(buildLateRecord({ ...base, beyondWindows: ['1m', '1h', '5m_s1m'], possibleDuplicate: true })!.possible_duplicate).toBe(true);
    expect(buildLateRecord({ ...base, beyondWindows: ['1m'] })!.possible_duplicate).toBe(false);
  });

  it('keys: tenant|event_id, stable, with | escaped in the tenant', () => {
    expect(lateKey('acme', 'e1')).toBe('acme|e1');
    expect(lateKey('a|b', 'e1')).toBe('a\\|b|e1');
  });

  it.each([
    [null, '<5s'], [4_999, '<5s'], [5_000, '<1m'], [59_999, '<1m'], [60_000, '<5m'], [299_999, '<5m'], [300_000, '<1h'], [3_599_999, '<1h'], [3_600_000, '>=1h'],
  ])('lateness %s ms is bucket %s', (ms, bucket) => {
    expect(latenessBucket(ms)).toBe(bucket);
  });
});
