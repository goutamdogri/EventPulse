// S6-F1: the source action record's Kafka timestamp survives the retry tiers (dlq_meta.source_ts of its dead letter).
import { RETRY_HEADERS } from '@eventpulse/retry';
import { readTierState, tierHeaders } from './router.js';
import { windowStart } from './store.js';

it('tier headers carry the origin timestamp and readTierState reads it back', () => {
  const origin = { topic: 'actions.pending', partition: 1, offset: '5', firstFailedAt: '2026-12-01T00:00:00.000Z', timestamp: '1796000000123' };
  const h = tierHeaders({}, { notBefore: 10, tierAttempts: 1 }, origin, null, null);
  expect(h[RETRY_HEADERS.originalTimestamp]).toBe('1796000000123');
  expect(readTierState(h).origin).toEqual(origin);
  const { timestamp: _t, ...old } = origin;
  expect(readTierState(tierHeaders({}, { notBefore: 10, tierAttempts: 1 }, old, null, null)).origin).toEqual(old);
});

it('action_log partition key: the action window start, the same for every copy of one action', () => {
  expect(windowStart({ window: { start: 1796000000000, end: 1796000060000 } }).toISOString()).toBe(new Date(1796000000000).toISOString());
});
