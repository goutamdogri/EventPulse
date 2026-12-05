import { REPLAY_HEADERS } from '@eventpulse/retry';
import { DLQ_HEADERS, dlqMetaColumns, originOf, sourceTs, toDlqMessage } from './dlq.js';

describe('toDlqMessage', () => {
  const raw = {
    partition: 5,
    offset: '2893',
    key: Buffer.from('poison-key'),
    value: Buffer.from('{"event_id": broken'),
    headers: { received_at: Buffer.from('2026-11-22T06:31:07.773Z'), request_id: Buffer.from('r-1') },
  };

  it('keeps the original key, bytes and headers and adds the dlq.* headers', () => {
    const m = toDlqMessage(
      { raw, errorClass: 'PERMANENT_PARSE', errorCode: 'invalid_json', errorMessage: 'Unexpected token b', attempts: 1 },
      { sourceTopic: 'events.raw', groupId: 'sink-postgres' },
      new Date('2026-11-22T07:00:00Z'),
    );
    expect(m.key).toBe(raw.key);
    expect(m.value).toBe(raw.value); // the very same bytes, not re-encoded
    expect(m.headers).toMatchObject({
      received_at: raw.headers.received_at,
      request_id: raw.headers.request_id,
      [DLQ_HEADERS.originalTopic]: 'events.raw',
      [DLQ_HEADERS.originalPartition]: '5',
      [DLQ_HEADERS.originalOffset]: '2893',
      [DLQ_HEADERS.consumerGroup]: 'sink-postgres',
      [DLQ_HEADERS.errorClass]: 'PERMANENT_PARSE',
      [DLQ_HEADERS.errorCode]: 'invalid_json',
      [DLQ_HEADERS.errorMessage]: 'Unexpected token b',
      [DLQ_HEADERS.attempts]: '1',
      [DLQ_HEADERS.failedAt]: '2026-11-22T07:00:00.000Z',
    });
  });

  it('truncates long error messages to 1 KB', () => {
    const m = toDlqMessage(
      { raw, errorClass: 'PERMANENT_DB', errorCode: '22001', errorMessage: 'x'.repeat(5000), attempts: 4 },
      { sourceTopic: 'events.raw', groupId: 'g' },
    );
    expect(Buffer.byteLength(m.headers[DLQ_HEADERS.errorMessage] as string)).toBeLessThanOrEqual(1027);
  });

  it('S3-F6: a replayed record that fails again keeps its replay.* headers (the replay loop guard reads replay.count)', () => {
    const replayed = { ...raw, headers: { ...raw.headers, [REPLAY_HEADERS.id]: 'r-77', [REPLAY_HEADERS.count]: Buffer.from('2'), [REPLAY_HEADERS.dlqOffset]: '9' } };
    const m = toDlqMessage(
      { raw: replayed, errorClass: 'PERMANENT_PARSE', errorCode: 'invalid_json', errorMessage: 'still broken', attempts: 0 },
      { sourceTopic: 'events.raw', groupId: 'sink-postgres' },
    );
    expect(m.headers[REPLAY_HEADERS.count]).toEqual(Buffer.from('2'));
    expect(m.headers[REPLAY_HEADERS.id]).toBe('r-77');
    expect(m.headers[DLQ_HEADERS.originalOffset]).toBe('2893'); // a new dead letter of the replayed record
  });
});

describe('S6-F1: dlq_meta.source_ts (partition key) from the source record\'s Kafka timestamp', () => {
  const ctx = { sourceTopic: 'events.raw', groupId: 'g' };
  const now = new Date('2026-12-01T10:00:00.000Z');
  const letter = (timestamp?: string) => ({ raw: { partition: 1, offset: '42', timestamp, key: null, value: Buffer.from('x') }, errorClass: 'PERMANENT_RECORD' as const, errorCode: 'c', errorMessage: 'm', attempts: 0 });

  it('the consumed record\'s timestamp becomes the origin\'s, the dead letter\'s header and source_ts', () => {
    const o = originOf(letter('1796000000123'), ctx, now);
    expect(o.timestamp).toBe('1796000000123');
    expect(toDlqMessage(letter('1796000000123'), ctx, now).headers[DLQ_HEADERS.originalTimestamp]).toBe('1796000000123');
    expect(sourceTs(o)).toBe(new Date(1796000000123).toISOString());
  });

  it('the same source record failing again later has the same source_ts (dedup hits the same unique row)', () => {
    const a = sourceTs(originOf(letter('1796000000123'), ctx, now));
    const b = sourceTs(originOf(letter('1796000000123'), ctx, new Date(now.getTime() + 86_400_000)));
    expect(a).toBe(b);
  });

  it('no timestamp (a record routed before Stage 6): first_failed_at, and no header', () => {
    const o = originOf(letter(undefined), ctx, now);
    expect(sourceTs(o)).toBe(now.toISOString());
    expect(DLQ_HEADERS.originalTimestamp in toDlqMessage(letter(undefined), ctx, now).headers).toBe(false);
  });

  it('dlqMetaColumns: 16 columns, the last one source_ts', () => {
    const cols = dlqMetaColumns([{ letter: letter('1796000000123'), origin: originOf(letter('1796000000123'), ctx, now), failedTopic: 'events.raw', dlqTopic: 'events.dlq', dlqPartition: 0, dlqOffset: '7', failedAt: now }] as never);
    expect(cols).toHaveLength(16);
    expect(cols[15]).toEqual([new Date(1796000000123).toISOString()]);
  });
});

// S6-F7 (step 7a): a salted record's dead letter keeps its key (tenant:bucket) and salt headers byte for byte, so a
// replay lands on the same partition as the original; the tenant of the dlq_meta row comes from the parsed value.
describe('toDlqMessage with a salted key', () => {
  it('keeps the salted key and the ep-salt / ep-bucket headers', () => {
    const raw = { partition: 3, offset: '7', key: Buffer.from('acme:5'), value: Buffer.from('{}'), headers: { 'ep-salt': Buffer.from('8'), 'ep-bucket': Buffer.from('5') } };
    const m = toDlqMessage({ raw, errorClass: 'PERMANENT_PARSE', errorCode: 'x', errorMessage: 'x', attempts: 1, tenantId: 'acme' }, { sourceTopic: 'events.raw', groupId: 'g' });
    expect(m.key).toBe(raw.key);
    expect(m.headers).toMatchObject({ 'ep-salt': raw.headers['ep-salt'], 'ep-bucket': raw.headers['ep-bucket'] });
  });
});
