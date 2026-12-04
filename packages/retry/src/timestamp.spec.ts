// S6-F1: the SOURCE record's Kafka timestamp travels with the origin (dlq_meta's partition key).
import { RETRY_HEADERS, parseRetryHeaders, retryHeaders, validTimestamp } from './router.js';
import { DLQ_HEADERS } from './headers.js';

describe('origin timestamp (S6-F1)', () => {
  const route = { kind: 'retry' as const, tier: 1, topic: 'x.retry.1', notBefore: 5, attempt: 1 };
  const failure = { errorClass: 'TRANSIENT_RECORD' as const, errorCode: 'e', errorMessage: 'm' };

  it('retry headers carry it and parseRetryHeaders reads it back', () => {
    const h = retryHeaders({}, route, { topic: 't', partition: 2, offset: '9', firstFailedAt: '2026-01-01T00:00:00.000Z', timestamp: '1796000000123' }, failure as never);
    expect(h[RETRY_HEADERS.originalTimestamp]).toBe('1796000000123');
    expect(parseRetryHeaders(h).origin).toEqual({ topic: 't', partition: 2, offset: '9', firstFailedAt: '2026-01-01T00:00:00.000Z', timestamp: '1796000000123' });
  });

  it('an origin without it (routed before Stage 6) has no header and parses without it', () => {
    const h = retryHeaders({}, route, { topic: 't', partition: 2, offset: '9', firstFailedAt: '2026-01-01T00:00:00.000Z' }, failure as never);
    expect(RETRY_HEADERS.originalTimestamp in h).toBe(false);
    expect(parseRetryHeaders(h).origin).toEqual({ topic: 't', partition: 2, offset: '9', firstFailedAt: '2026-01-01T00:00:00.000Z' });
  });

  it('validTimestamp: digits only', () => {
    expect(validTimestamp('1796000000123')).toBe('1796000000123');
    for (const v of [undefined, null, '', 'soon', '-1', '1.5', '9'.repeat(16)]) expect(validTimestamp(v as never)).toBeUndefined();
    expect(DLQ_HEADERS.originalTimestamp).toBe('dlq.original_timestamp');
  });
});
