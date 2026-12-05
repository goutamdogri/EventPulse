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
  it('step 6b: cutover knobs; fencing off and the DUAL_WRITE hold for experiments / operators; bad values refused', () => {
    expect(loadConfig(base)).toMatchObject({ fencing: true, holdAt: null, maxFreezeMs: 2_000, safetyPeriodMs: 3_600_000, verifyMaxRetries: 3, verifyDiffBatch: 5_000 });
    const c = loadConfig({ ...base, MIGRATION_FENCING: 'off', MIGRATION_HOLD_AT: 'dual_write', CUTOVER_MAX_FREEZE_MS: '500', MIGRATION_SAFETY_PERIOD_MS: '0', VERIFY_MAX_RETRIES: '1' });
    expect(c).toMatchObject({ fencing: false, holdAt: 'DUAL_WRITE', maxFreezeMs: 500, safetyPeriodMs: 0, verifyMaxRetries: 1 });
    expect(() => loadConfig({ ...base, MIGRATION_FENCING: 'yes' })).toThrow(/MIGRATION_FENCING/);
    expect(() => loadConfig({ ...base, MIGRATION_HOLD_AT: 'COPYING' })).toThrow(/MIGRATION_HOLD_AT/);
  });
});
