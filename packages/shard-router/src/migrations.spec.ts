import { FINAL_STATES, MIGRATION_STATES, TRANSITIONS, canTransition, newMigrationId } from './migrations.js';
import { NOT_MIGRATED, TENANT_TABLES, tenantTable } from './tenant-tables.js';

describe('migration state machine (S6-F6)', () => {
  it('the happy path is a chain of allowed edges', () => {
    const path = ['PLANNED', 'COPYING', 'DUAL_WRITE', 'VERIFYING', 'CUTOVER', 'CLEANUP', 'DONE'] as const;
    for (let i = 0; i < path.length - 1; i++) expect(canTransition(path[i], path[i + 1])).toBe(true);
  });
  it('abort is possible from every state before CLEANUP, and only to ABORTING', () => {
    for (const s of ['PLANNED', 'COPYING', 'DUAL_WRITE', 'VERIFYING', 'CUTOVER'] as const) expect(canTransition(s, 'ABORTING')).toBe(true);
    for (const s of ['CLEANUP', 'DONE', 'ABORTED'] as const) expect(canTransition(s, 'ABORTING')).toBe(false);
    expect(TRANSITIONS.ABORTING).toEqual(['ABORTED']);
  });
  it('final states have no way out; no state skips ahead or jumps back to PLANNED', () => {
    for (const s of FINAL_STATES) expect(TRANSITIONS[s]).toEqual([]);
    for (const s of MIGRATION_STATES) expect(canTransition(s, 'PLANNED')).toBe(false);
    expect(canTransition('PLANNED', 'DUAL_WRITE')).toBe(false);
    expect(canTransition('COPYING', 'CUTOVER')).toBe(false);
    expect(canTransition('CLEANUP', 'DUAL_WRITE')).toBe(false); // after the flip only forward
    expect(canTransition('VERIFYING', 'DUAL_WRITE')).toBe(true); // a mismatch goes back to catch-up
  });
  it('ids: m_ + ULID, time-ordered', () => {
    const a = newMigrationId(1_700_000_000_000);
    const b = newMigrationId(1_700_000_000_001);
    expect(a).toMatch(/^m_[0-9A-HJKMNP-TV-Z]{26}$/);
    expect(a.slice(0, 12) < b.slice(0, 12)).toBe(true);
  });
});

describe('tenant table registry (S6-F6)', () => {
  it('parents before children (FK order), every table once, a primary key each', () => {
    const names = TENANT_TABLES.map((t) => t.table);
    expect(new Set(names).size).toBe(names.length);
    expect(names[0]).toBe('tenants');
    expect(names.indexOf('webhook_endpoints')).toBeLessThan(names.indexOf('rules')); // rules.endpoint_id -> webhook_endpoints
    for (const t of TENANT_TABLES) expect(t.pk.length).toBeGreaterThan(0);
    for (const n of Object.keys(NOT_MIGRATED)) expect(names).not.toContain(n);
  });
  it('lookup', () => {
    expect(tenantTable('rules').pk).toEqual(['rule_id']);
    expect(() => tenantTable('outbox')).toThrow(/not a tenant table/);
  });
});
