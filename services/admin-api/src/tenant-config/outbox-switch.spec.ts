import { describe, expect, it, vi } from 'vitest';
import type { Pool } from 'pg';
import { loadConfig } from '../config.js';
import { TenantConfigService } from './tenant-config.service.js';

const base = { ADMIN_API_KEY: 'x'.repeat(16), DATABASE_URL: 'postgres://unused' };

describe('OUTBOX_ENQUEUE_ENABLED (C14)', () => {
  it('is on by default', () => {
    expect(loadConfig(base).outboxEnqueue).toBe(true);
  });

  it('cannot be turned off without DEBUG_FAULTS=true', () => {
    expect(() => loadConfig({ ...base, OUTBOX_ENQUEUE_ENABLED: 'false' })).toThrow(/DEBUG_FAULTS/);
    expect(loadConfig({ ...base, OUTBOX_ENQUEUE_ENABLED: 'false', DEBUG_FAULTS: 'true' }).outboxEnqueue).toBe(false);
  });

  it.each([
    [true, 1],
    [false, 0],
  ])('enabled=%s -> %i outbox insert(s) in the committed transaction', async (enabled, inserts) => {
    const sql: string[] = [];
    const client = {
      query: vi.fn(async (q: string) => {
        sql.push(q);
        if (q.includes('FOR UPDATE')) return { rowCount: 1, rows: [{ version: 1 }] };
        if (q.includes('INSERT INTO tenant_config')) return { rowCount: 1, rows: [{ version: 2, updated_at: new Date() }] };
        if (q.includes('txid_current_if_assigned')) return { rowCount: 1, rows: [{ xid: '1' }] };
        if (q.includes('INSERT INTO outbox')) return { rowCount: 1, rows: [{ id: '7' }] };
        return { rowCount: 0, rows: [] };
      }),
      release: vi.fn(),
    };
    const inc = vi.fn();
    const svc = new TenantConfigService(
      { connect: async () => client } as unknown as Pool,
      { configTopic: 't', outboxNotify: true, outboxEnqueue: enabled } as never,
      { hit: vi.fn(), maybeFail: vi.fn() } as never,
      { serde: { ready: true, encode: () => Buffer.from('x') } } as never,
      { enqueued: { labels: () => ({ inc }) } } as never,
    );
    const r = await svc.put('t1', {}, { kind: 'none' });
    expect(sql.filter((q) => q.includes('INSERT INTO outbox'))).toHaveLength(inserts);
    expect(sql.filter((q) => q.includes('pg_notify'))).toHaveLength(inserts);
    expect(sql.at(-1)).toBe('COMMIT');
    expect(inc).toHaveBeenCalledTimes(inserts);
    expect(r.outbox_id).toBe(enabled ? '7' : '');
  });
});
