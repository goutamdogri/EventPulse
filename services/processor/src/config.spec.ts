import { loadConfig } from './config.js';

const base = { DATABASE_URL: 'postgres://x/y' };

describe('loadConfig', () => {
  it('defaults: id processor-1, the three windows, group processor on events.raw, rebuild from earliest', () => {
    const c = loadConfig(base);
    expect(c.processorId).toBe('processor-1');
    expect(c.windows.map((w) => [w.name, w.sizeMs, w.slideMs])).toEqual([['1m', 60_000, 60_000], ['1h', 3_600_000, 3_600_000], ['5m_s1m', 300_000, 60_000]]);
    expect(c.consumer).toMatchObject({ topic: 'events.raw', groupId: 'processor', partitionsConcurrently: 6 });
    expect(c).toMatchObject({ start: 'earliest', debugState: false, port: 8040, maxKeysPerPartition: 1_000_000, valuePath: ['value'] });
    expect(c.watermark).toEqual({ outOfOrdernessMs: 10_000, idleTimeoutMs: 30_000, idleDetection: true, idleAdvance: 'off' });
    expect(c).toMatchObject({ allowedLatenessMs: 120_000, timerTickMs: 1_000, late: { topic: 'events.late', subject: 'events.late-value' } });
    expect(c.emit).toEqual({ topic: 'aggregates.out', early: true, earlyIntervalMs: 1_000, maxPending: 100_000, batchMax: 5_000, sendTimeoutMs: 30_000 });
    expect(c.debugFlush).toBe(false);
  });

  it('custom windows, value field and key bound', () => {
    const c = loadConfig({ ...base, PROCESSOR_WINDOWS: '10s:10000:10000', AGG_VALUE_FIELD: 'm.ms', PROCESSOR_MAX_KEYS_PER_PARTITION: '50' });
    expect(c.windows).toEqual([{ name: '10s', sizeMs: 10_000, slideMs: 10_000 }]);
    expect(c.valuePath).toEqual(['m', 'ms']);
    expect(c.maxKeysPerPartition).toBe(50);
  });

  it.each([
    [{ ...base, PROCESSOR_ID: 'bad id' }, /PROCESSOR_ID/],
    [{ ...base, PROCESSOR_WINDOWS: '1m:90000:60000' }, /multiple/],
    [{ ...base, PROCESSOR_START: 'committed' }, /PROCESSOR_START/],
    [{}, /DATABASE_URL/],
    [{ ...base, ALLOWED_LATENESS_MS: '-1' }, /ALLOWED_LATENESS_MS/],
    [{ ...base, IDLE_ADVANCE: 'sometimes' }, /IDLE_ADVANCE/],
  ])('rejects %j', (env, msg) => {
    expect(() => loadConfig(env as Record<string, string>)).toThrow(msg);
  });
});
