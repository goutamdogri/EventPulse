import { loadConfig } from './config.js';

const base = { CLICKHOUSE_PASSWORD: 'p', DATABASE_URL: 'postgres://x/y' };

describe('loadConfig', () => {
  it('defaults: roles raw, late and agg, group sink-clickhouse on events.raw, 10k rows / 16 MiB / 1 s batches, dedup token on', () => {
    const c = loadConfig(base);
    expect(c.roles).toEqual(['raw', 'late', 'agg']);
    expect(c.late).toEqual({ topic: 'events.late', groupId: 'sink-clickhouse-late', table: 'late_events', subject: 'events.late-value' });
    expect(c.consumer).toMatchObject({ topic: 'events.raw', groupId: 'sink-clickhouse', fromBeginning: true });
    expect(c.batch).toMatchObject({ table: 'events_raw', maxRows: 10_000, maxBytes: 16 * 1024 * 1024, flushIntervalMs: 1000, maxBufferedRows: 40_000, dedupToken: true, asyncInsert: false });
    expect(c.dlq).toEqual({ enabled: true, topic: 'events.dlq' });
    expect(c.valuePath).toEqual(['value']);
    expect(c.port).toBe(8030);
  });

  it('rejects unknown roles, a missing DATABASE_URL with the DLQ on, and inconsistent limits', () => {
    expect(() => loadConfig({ ...base, SINK_ROLES: 'raw,pg' })).toThrow(/unknown role "pg"/);
    expect(() => loadConfig({ CLICKHOUSE_PASSWORD: 'p' })).toThrow(/DATABASE_URL/);
    expect(loadConfig({ CLICKHOUSE_PASSWORD: 'p', SINK_DLQ_ENABLED: 'false' }).dlq.enabled).toBe(false);
    expect(() => loadConfig({ ...base, CH_BATCH_MAX_ROWS: '100', CH_MAX_BUFFERED_ROWS: '50' })).toThrow(/CH_MAX_BUFFERED_ROWS/);
    expect(() => loadConfig({ ...base, AGG_VALUE_FIELD: 'a..b' })).toThrow(/AGG_VALUE_FIELD/);
    expect(() => loadConfig({ ...base, CH_BATCH_MAX_ROWS: '0' })).toThrow();
  });

  it('a nested value field', () => {
    expect(loadConfig({ ...base, AGG_VALUE_FIELD: 'metrics.latency_ms' }).valuePath).toEqual(['metrics', 'latency_ms']);
  });
});
