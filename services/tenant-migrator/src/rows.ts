// Moving rows between shards (Stage 6, step 6a, S6-F6): the copy, the catch-up and the abort's delete all go through
// these few statements, driven by the tenant-table registry (packages/shard-router/src/tenant-tables.ts).
//
// Rows travel as jsonb (to_jsonb on the source, jsonb_populate_recordset on the target): every column type of the
// tenant tables round-trips exactly (timestamptz with microseconds, bytea as \x hex, jsonb, arrays, numeric), and the
// target statement does not depend on the column order.
import type { Pool, PoolClient } from 'pg';
import { TENANT_TABLES } from '@eventpulse/shard-router';
import type { TenantTable } from '@eventpulse/shard-router';

type Q = Pick<Pool | PoolClient, 'query'>;

/** Registry names are fixed identifiers; quoted anyway. */
const id = (s: string) => `"${s.replace(/"/g, '""')}"`;
const pkList = (t: TenantTable) => t.pk.map(id).join(', ');
const params = (from: number, n: number) => Array.from({ length: n }, (_, i) => `$${from + i}`).join(', ');

const columnsCache = new Map<string, string[]>();
/** The table's columns (cached; the schema-parity test keeps them identical on every shard). */
export async function columnsOf(q: Q, table: string): Promise<string[]> {
  let c = columnsCache.get(table);
  if (!c) {
    const r = await q.query("SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position", [table]);
    c = r.rows.map((x) => x.column_name as string);
    if (c.length === 0) throw new Error(`table ${table} has no columns (not migrated?)`);
    columnsCache.set(table, c);
  }
  return c;
}

/** The primary key values of a row (jsonb), in key order: a cursor or a changelog key. */
export const pkOf = (t: TenantTable, row: Record<string, unknown>): unknown[] => t.pk.map((c) => row[c]);

/** One batch of the tenant's rows after `cursor` (by primary key), as jsonb. */
export async function readBatch(src: Q, t: TenantTable, tenantId: string, cursor: unknown[] | null, limit: number): Promise<Record<string, unknown>[]> {
  const after = cursor ? `AND (${pkList(t)}) > (${params(2, t.pk.length)})` : '';
  const r = await src.query(
    `SELECT to_jsonb(x) AS j FROM ${id(t.table)} x WHERE tenant_id = $1 ${after} ORDER BY ${pkList(t)} LIMIT ${Number(limit)}`,
    [tenantId, ...(cursor ?? [])],
  );
  return r.rows.map((x) => x.j);
}

/** Upsert rows (jsonb) on the target: a repeated batch or an old row re-applied is harmless. */
export async function upsertRows(dst: Q, t: TenantTable, rows: Record<string, unknown>[]): Promise<number> {
  if (rows.length === 0) return 0;
  const cols = await columnsOf(dst, t.table);
  const rest = cols.filter((c) => !t.pk.includes(c));
  const conflict = rest.length === 0 ? 'DO NOTHING' : `DO UPDATE SET ${rest.map((c) => `${id(c)} = EXCLUDED.${id(c)}`).join(', ')}`;
  const r = await dst.query(
    `INSERT INTO ${id(t.table)} (${cols.map(id).join(', ')})
     SELECT ${cols.map(id).join(', ')} FROM jsonb_populate_recordset(NULL::${id(t.table)}, $1::jsonb)
     ON CONFLICT (${pkList(t)}) ${conflict}`,
    [JSON.stringify(rows)],
  );
  return r.rowCount ?? rows.length;
}

/** The CURRENT row of a key on the source (null = it does not exist any more). */
export async function currentRow(src: Q, t: TenantTable, pk: unknown[]): Promise<Record<string, unknown> | null> {
  const r = await src.query(`SELECT to_jsonb(x) AS j FROM ${id(t.table)} x WHERE (${pkList(t)}) = (${params(1, t.pk.length)})`, pk);
  return r.rows[0]?.j ?? null;
}

export async function deleteKey(dst: Q, t: TenantTable, pk: unknown[]): Promise<number> {
  const r = await dst.query(`DELETE FROM ${id(t.table)} WHERE (${pkList(t)}) = (${params(1, t.pk.length)})`, pk);
  return r.rowCount ?? 0;
}

/** Every row of the tenant on a shard, children first (reverse FK order): the abort's cleanup of the target. */
export async function deleteTenant(c: Q, tenantId: string): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  for (const t of [...TENANT_TABLES].reverse()) out[t.table] = (await c.query(`DELETE FROM ${id(t.table)} WHERE tenant_id = $1`, [tenantId])).rowCount ?? 0;
  return out;
}

/** Rows of the tenant per table on a shard. */
export async function countTenant(c: Q, tenantId: string): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  for (const t of TENANT_TABLES) out[t.table] = Number((await c.query(`SELECT count(*) AS n FROM ${id(t.table)} WHERE tenant_id = $1`, [tenantId])).rows[0].n);
  return out;
}

/** After the copy: sequence-backed columns on the target above every copied id (new rows there never collide). */
export async function bumpSequences(dst: Q): Promise<void> {
  for (const t of TENANT_TABLES) {
    if (!t.sequence) continue;
    await dst.query(`SELECT setval($1, greatest((SELECT coalesce(max(${id(t.sequence.column)}), 0) FROM ${id(t.table)}), (SELECT last_value FROM ${id(t.sequence.name)})))`, [t.sequence.name]);
  }
}
