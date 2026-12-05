// S6-F2: the snapshot through a ReadRouter: tolerant, min-version aware, unknown tenants confirmed on the primary.
import { cacheConfigFromEnv } from '@eventpulse/cache';
import { SNAPSHOT_SQL, loadTenantSnapshotRouted } from './snapshot.js';
import { createTenantConfigCache } from './cache.js';

const row = (v: number) => ({ tenant_id: 'acme', config_version: v, config: { a: v }, tenant_config_version: 1, endpoint_ids: [] });

it('reads SNAPSHOT_SQL as route cfg.snapshot, tolerant, with the min version and primaryOnEmpty', async () => {
  const calls: any[] = [];
  const reads = { read: async (sql: string, params: unknown[], opts: any) => (calls.push({ sql, params, opts }), { rows: [row(7)], rowCount: 1, source: 'replica', reason: 'ok' }) };
  const s = await loadTenantSnapshotRouted(reads as never, 'acme', 7);
  expect(s?.version).toBe(7);
  expect(calls[0].sql).toBe(SNAPSHOT_SQL);
  expect(calls[0].params).toEqual(['acme']);
  expect(calls[0].opts).toMatchObject({ route: 'cfg.snapshot', class: 'tolerant', minVersion: 7, primaryOnEmpty: true });
  expect(calls[0].opts.versionOf(row(9))).toBe(9);
});

it('the cache passes the invalidated version to the routed load', async () => {
  const seen: number[] = [];
  const reads = { read: async (_s: string, _p: unknown[], opts: any) => (seen.push(opts.minVersion), { rows: [row(Math.max(opts.minVersion, 1))], rowCount: 1, source: 'replica', reason: 'ok' }) };
  const c = createTenantConfigCache(reads as never, { ...cacheConfigFromEnv({}), l2: 'off' }, { ttlMs: 60_000, jitter: 0, negativeTtlMs: 1_000, staleMaxAgeMs: 0 });
  await c.get('acme');
  await c.invalidate('acme', 12);
  expect((await c.get('acme'))?.version).toBe(12);
  expect(seen).toEqual([0, 12]);
  c.close();
});
