import { loadConfig } from './config.js';

const base = { DATABASE_URL: 'postgres://u:p@h:6432/eventpulse' };

describe('tenant-migrator config', () => {
  it('defaults; the directory derived from a PgBouncer DATABASE_URL', () => {
    const c = loadConfig(base);
    expect(c).toMatchObject({ port: 8100, concurrency: 2, leaseMs: 15_000, batch: 500, rowsPerS: 0, catchupMaxRows: 10, catchupStableMs: 2_000, capture: true, only: [], adminKey: null });
    expect(c.directoryUrl).toBe('postgres://u:p@h:6432/directory');
  });
  it('knobs, MIGRATOR_ONLY, capture off for the experiment; bad values refused', () => {
    const c = loadConfig({ ...base, MIGRATOR_ONLY: 'm_a, m_b', MIGRATION_CAPTURE: 'off', MIGRATION_ROWS_PER_S: '1500', DIRECTORY_URL: 'postgres://x/directory_test' });
    expect(c).toMatchObject({ only: ['m_a', 'm_b'], capture: false, rowsPerS: 1500, directoryUrl: 'postgres://x/directory_test' });
    expect(() => loadConfig({ ...base, MIGRATION_CAPTURE: 'maybe' })).toThrow(/MIGRATION_CAPTURE/);
    expect(() => loadConfig({})).toThrow(/DATABASE_URL/);
    expect(() => loadConfig({ DATABASE_URL: 'postgres://u@h:5432/x' })).toThrow(/DIRECTORY_URL/);
  });
});
