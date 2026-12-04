import { MemoryL2, cacheConfigFromEnv } from '@eventpulse/cache';
import { SNAPSHOT_SQL, createTenantConfigCache, lostInvalidationBoundMs, tenantConfigCacheConfigFromEnv } from './index.js';

const row = (version: number) => ({ tenant_id: 'acme', config_version: version, config: { retention_days: 7 }, tenant_config_version: 1, endpoint_ids: ['e_1'], rate_per_s: null });

describe('tenant config cache', () => {
  it('cfg:{tenant} -> snapshot with version = config_version; unknown tenant negative cached; invalidation reloads', async () => {
    const calls: string[] = [];
    let version = 3;
    const q = {
      async query(sql: string, params?: unknown[]) {
        expect(sql).toBe(SNAPSHOT_SQL);
        calls.push(params![0] as string);
        return { rows: params![0] === 'acme' ? [row(version)] : [] };
      },
    };
    const l2 = new MemoryL2();
    const c = createTenantConfigCache(q, cacheConfigFromEnv({}), tenantConfigCacheConfigFromEnv({}), { l2 });
    const s = await c.get('acme');
    expect(s).toMatchObject({ tenantId: 'acme', version: 3, config: { retention_days: 7 }, endpointIds: ['e_1'], limits: { source: 'default', rate_per_s: 100 } });
    await c.get('acme');
    expect(await c.get('ghost')).toBeNull();
    expect(await c.get('ghost')).toBeNull();
    expect(calls).toEqual(['acme', 'ghost']);
    expect(l2.data.has('cfg:acme')).toBe(true);
    version = 4;
    await c.invalidate('acme', 4);
    expect((await c.get('acme'))!.version).toBe(4);
  });

  it('env defaults (PRD) and the lost-invalidation bound', () => {
    const cfg = tenantConfigCacheConfigFromEnv({});
    expect(cfg).toEqual({ ttlMs: 300_000, jitter: 0.2, negativeTtlMs: 30_000, staleMaxAgeMs: 900_000 });
    expect(lostInvalidationBoundMs(cfg)).toBe(360_000);
    expect(() => tenantConfigCacheConfigFromEnv({ CFG_TTL_MS: '0' })).toThrow(/CFG_TTL_MS/);
  });
});
