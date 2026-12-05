import { loadConfig, parseShardUrls } from './config.js';
import { DEFAULT_SPECS, validateSpecs } from './specs.js';

const base = { DATABASE_URL: 'postgres://u@h:6432/eventpulse' };

describe('partition-maint config', () => {
  it('defaults: core (core + shard roles), the five tables, every 10 min, lock_timeout 2 s', () => {
    const c = loadConfig(base);
    // S6-F5: a PgBouncer DATABASE_URL also gives the directory (its outbox), derived; "off" removes it
    expect(c.databases[0]).toEqual({ id: 'core', url: base.DATABASE_URL, roles: ['core', 'shard'] });
    expect(c.databases.slice(1).map((d) => ({ id: d.id, roles: d.roles }))).toEqual(/:6432\//.test(base.DATABASE_URL) ? [{ id: 'directory', roles: ['directory'] }] : []);
    expect(loadConfig({ ...base, PARTITION_MAINT_DIRECTORY_URL: 'off' }).databases).toHaveLength(1);
    expect(loadConfig({ ...base, PARTITION_MAINT_DIRECTORY_URL: 'postgres://h:6432/directory' }).databases[1]).toEqual({ id: 'directory', url: 'postgres://h:6432/directory', roles: ['directory'] });
    expect(c.specs.map((s) => s.table)).toEqual(['outbox', 'alert_transitions', 'action_log', 'webhook_security_audit', 'dlq_meta']);
    expect(c).toMatchObject({ port: 8110, intervalMs: 600_000, lockTimeoutMs: 2_000, fixedNow: null, heartbeatIntervalMs: 1_000 });
  });

  it('shards from PARTITION_MAINT_SHARD_URLS (tenant tables only); bad entries refused', () => {
    expect(parseShardUrls('s2=postgres://a/b, s3=postgres://a/c')).toEqual([{ id: 's2', url: 'postgres://a/b', roles: ['shard'] }, { id: 's3', url: 'postgres://a/c', roles: ['shard'] }]);
    expect(() => parseShardUrls('s2')).toThrow();
    expect(() => parseShardUrls('core=postgres://a/b')).toThrow(/duplicate/);
    expect(() => parseShardUrls('s2=postgres://a/b,s2=postgres://a/c')).toThrow(/duplicate/);
  });

  it('PARTITION_MAINT_NOW is a test knob (DEBUG_FAULTS only)', () => {
    expect(() => loadConfig({ ...base, PARTITION_MAINT_NOW: '2027-01-01T00:00:00Z' })).toThrow(/DEBUG_FAULTS/);
    expect(loadConfig({ ...base, DEBUG_FAULTS: 'true', PARTITION_MAINT_NOW: '2027-01-01T00:00:00Z' }).fixedNow).toBe(Date.parse('2027-01-01T00:00:00Z'));
    expect(loadConfig({ ...base, DEBUG_FAULTS: 'true', PARTITION_MAINT_NOW: '1796000000000' }).fixedNow).toBe(1796000000000);
    expect(() => loadConfig({ ...base, DEBUG_FAULTS: 'true', PARTITION_MAINT_NOW: 'soon' })).toThrow();
  });

  it('specs: the defaults are valid; overrides are validated', () => {
    expect(validateSpecs(JSON.parse(JSON.stringify(DEFAULT_SPECS)))).toHaveLength(5);
    expect(() => validateSpecs([])).toThrow();
    expect(() => validateSpecs([{ table: 'x; drop', key: 'at', granularity: 'month', premake: 1, retentionDays: 1 }])).toThrow(/identifiers/);
    expect(() => validateSpecs([{ table: 'x', key: 'at', granularity: 'week', premake: 1, retentionDays: 1 }])).toThrow(/granularity/);
    expect(validateSpecs([{ table: 'x', key: 'at', granularity: 'day', premake: 2, retentionDays: 0.5 }])[0]).toMatchObject({ safety: 'none', roles: ['shard'] });
  });
});
