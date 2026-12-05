// S6-F2: API key lookups through a ReadRouter: tolerant, unknown keys confirmed on the primary, min version kept.
import { cacheConfigFromEnv } from '@eventpulse/cache';
import { API_KEY_SQL, createApiKeyCache } from './index.js';

it('route auth.api_key, tolerant, primaryOnEmpty, min version from the invalidation; revoked -> null', async () => {
  const calls: any[] = [];
  let answer: any[] = [{ tenant_id: 't1', revoked: false, config_version: 3 }];
  const reads = { read: async (sql: string, params: unknown[], opts: any) => (calls.push({ sql, params, opts }), { rows: answer, rowCount: answer.length, source: 'replica', reason: 'ok' }) };
  const c = createApiKeyCache(reads as never, { ...cacheConfigFromEnv({}), l2: 'off' }, { ttlMs: 60_000, negativeTtlMs: 1_000, jitter: 0 });
  expect(await c.get('h1')).toBe('t1');
  expect(calls[0]).toMatchObject({ sql: API_KEY_SQL, params: ['h1'], opts: { route: 'auth.api_key', class: 'tolerant', minVersion: 0, primaryOnEmpty: true } });
  expect(calls[0].opts.versionOf({ config_version: '5' })).toBe(5);
  answer = [{ tenant_id: 't1', revoked: true, config_version: 4 }];
  await c.invalidate('h1', 4);
  expect(await c.get('h1')).toBeNull();
  expect(calls[1].opts.minVersion).toBe(4);
  c.close();
});
