// Stage 6 (step 0): a comparable description of the tenant tables of one database, for the schema-parity test.
// Everything is read from the catalogs and normalized to text, so two shards compare with a plain deep-equal.

import { NOT_MIGRATED, TENANT_TABLES as REGISTRY } from '@eventpulse/shard-router';
import pg from 'pg';

/**
 * The tenant-scoped tables every shard holds (db/shard-migrations/0001_baseline.sql). Step 5b moves this list to
 * packages/shard-router (the one registry the migrator, the verifier and the fencing triggers also use).
 */
// S6-F6 (step 6a): the registry of packages/shard-router plus the shard tables that are not tenant data to move
export const TENANT_TABLES: readonly string[] = [...REGISTRY.map((t) => t.table), ...Object.keys(NOT_MIGRATED)];

export interface TableShape {
  kind: string;                // r (table) or p (partitioned table)
  columns: string[];           // "name type nullability default"
  constraints: string[];       // "name: definition"
  indexes: string[];           // index definitions
  triggers: string[];          // trigger definitions (internal FK triggers excluded)
  partitionKey: string | null; // pg_get_partkeydef, for partitioned tables
}

export type SchemaShape = Record<string, TableShape | null>;

export async function readSchema(url: string, tables: readonly string[] = TENANT_TABLES): Promise<SchemaShape> {
  const c = new pg.Client({ connectionString: url, connectionTimeoutMillis: 5_000 });
  await c.connect();
  try {
    const out: SchemaShape = {};
    for (const t of tables) {
      const rel = await c.query<{ oid: number; relkind: string }>(
        `SELECT c.oid, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = 'public' AND c.relname = $1 AND c.relkind IN ('r','p')`, [t]);
      if (rel.rowCount === 0) { out[t] = null; continue; }
      const { oid, relkind } = rel.rows[0];
      const columns = (await c.query<{ s: string }>(
        `SELECT a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END
                || coalesce(' default ' || pg_get_expr(d.adbin, d.adrelid), '') AS s
           FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
          WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum`, [oid])).rows.map((r) => r.s);
      const constraints = (await c.query<{ s: string }>(
        `SELECT conname || ': ' || pg_get_constraintdef(oid) AS s FROM pg_constraint WHERE conrelid = $1 ORDER BY conname`,
        [oid])).rows.map((r) => r.s);
      const indexes = (await c.query<{ s: string }>(
        `SELECT pg_get_indexdef(indexrelid) AS s FROM pg_index WHERE indrelid = $1 ORDER BY 1`, [oid])).rows.map((r) => r.s);
      const triggers = (await c.query<{ s: string }>(
        `SELECT pg_get_triggerdef(oid) AS s FROM pg_trigger WHERE tgrelid = $1 AND NOT tgisinternal ORDER BY tgname`,
        [oid])).rows.map((r) => r.s);
      const partitionKey = relkind === 'p'
        ? (await c.query<{ s: string }>('SELECT pg_get_partkeydef($1) AS s', [oid])).rows[0].s
        : null;
      out[t] = { kind: relkind, columns, constraints, indexes, triggers, partitionKey };
    }
    return out;
  } finally {
    await c.end();
  }
}

/** Human-readable differences between a reference shape and another one ([] = identical). */
export function diffSchemas(refName: string, ref: SchemaShape, name: string, other: SchemaShape): string[] {
  const diffs: string[] = [];
  for (const t of new Set([...Object.keys(ref), ...Object.keys(other)])) {
    const a = ref[t];
    const b = other[t];
    if (!a || !b) {
      if (a !== b) diffs.push(`${t}: ${a ? `missing on ${name}` : `missing on ${refName}`}`);
      continue;
    }
    if (a.kind !== b.kind) diffs.push(`${t}: kind ${refName}=${a.kind} ${name}=${b.kind}`);
    if (a.partitionKey !== b.partitionKey) diffs.push(`${t}: partition key ${refName}=${a.partitionKey} ${name}=${b.partitionKey}`);
    for (const k of ['columns', 'constraints', 'indexes', 'triggers'] as const) {
      const onlyA = a[k].filter((x) => !b[k].includes(x));
      const onlyB = b[k].filter((x) => !a[k].includes(x));
      for (const x of onlyA) diffs.push(`${t}.${k}: only on ${refName}: ${x}`);
      for (const x of onlyB) diffs.push(`${t}.${k}: only on ${name}: ${x}`);
      if (onlyA.length === 0 && onlyB.length === 0 && a[k].join('\n') !== b[k].join('\n')) {
        diffs.push(`${t}.${k}: same entries, different order`);
      }
    }
  }
  return diffs;
}
