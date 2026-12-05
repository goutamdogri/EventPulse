// Stage 6 (step 0): every shard's tenant schema is identical (columns, constraints, indexes, triggers, partitioning).
// One tenant-table DDL change must land on every shard (db/shard-migrations, make migrate-shards); this catches drift,
// for example a migration applied to some shards only, or a hand-made change on one of them.

import pg from 'pg';
import { resolveTargets } from '@eventpulse/pg-migrate/targets';
import { TENANT_TABLES, diffSchemas, readSchema } from '../src/schema.ts';

const targets = resolveTargets('shards', 'test');

describe('shard schema parity (test databases)', () => {
  it('every shard has applied the same shard migrations', async () => {
    const applied: Record<string, string[]> = {};
    for (const t of targets) {
      const c = new pg.Client({ connectionString: t.url });
      await c.connect();
      try {
        applied[t.id] = (await c.query('SELECT name FROM shard_pgmigrations ORDER BY name')).rows.map((r) => r.name);
      } finally {
        await c.end();
      }
    }
    const ref = applied[targets[0].id];
    expect(ref.length).toBeGreaterThan(0);
    for (const t of targets) expect(applied[t.id], `${t.id} vs ${targets[0].id}`).toEqual(ref);
  });

  it('every tenant table exists on every shard and is identical', async () => {
    const shapes = await Promise.all(targets.map((t) => readSchema(t.url)));
    for (const [i, s] of shapes.entries()) {
      for (const tbl of TENANT_TABLES) expect(s[tbl], `${targets[i].id}.${tbl}`).not.toBeNull();
    }
    const diffs = shapes.slice(1).flatMap((s, i) => diffSchemas(targets[0].id, shapes[0], targets[i + 1].id, s));
    expect(diffs).toEqual([]);
  });

  it('detects a difference (the check is not vacuous)', () => {
    const base = { kind: 'r', columns: ['a text'], constraints: [], indexes: [], triggers: [], partitionKey: null };
    const diffs = diffSchemas('x', { t: base }, 'y', { t: { ...base, columns: ['a text not null'] } });
    expect(diffs).toEqual(['t.columns: only on x: a text', 't.columns: only on y: a text not null']);
    expect(diffSchemas('x', { t: base }, 'y', { t: null })).toEqual(['t: missing on y']);
  });
});
