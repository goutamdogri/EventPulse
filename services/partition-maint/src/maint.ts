// One maintenance pass over one table of one database (Stage 6, step 3b, S6-F1). Order matters:
//
//   1. repair the DEFAULT partition   rows that landed there (no partition existed for their period: the job was down
//                                     when the period started) move to a new partition of their own, in ONE
//                                     transaction: DETACH default, CREATE partition, INSERT rows, DELETE them from the
//                                     detached default, ATTACH it back. A crash rolls all of it back (crash point
//                                     partition-maint:mid-default-split). It runs first: creating a partition for a
//                                     period that has rows in DEFAULT would fail.
//   2. create ahead                   every period from now through now + premake periods
//   3. retention                      a partition whose newest possible row is older than retentionDays: safety
//                                     check, then DETACH (transaction 1, the check repeated under the lock), then
//                                     DROP (transaction 2). A crash between them (partition-maint:after-detach-before-
//                                     drop) leaves a detached table named like a partition: the next pass drops it.
//   4. measure                        partitions, bytes, coverage ahead, rows in DEFAULT
//
// Every DDL transaction takes pg_try_advisory_xact_lock(hashtext('ep-partition-maint:<table>')) first (another
// instance on the same database skips the table: single active instance without a session, so it works through
// PgBouncer's transaction pool) and SET LOCAL lock_timeout: DDL that waits for a lock queues every later writer of
// the table behind it, so it gives up after lockTimeoutMs and tries again next pass.
//
// DETACH ... CONCURRENTLY is not used: Postgres refuses it on a table that has a DEFAULT partition.

import type { Pool, PoolClient } from 'pg';
import { withTx } from '@eventpulse/pg';
import { isExpired, parseBound, partitionName, periodNext, periodOfName, periodStart, periodsBetween } from './periods.js';
import type { Granularity } from './periods.js';
import type { TableSpec } from './specs.js';

export const DAY_MS = 86_400_000;

export interface MaintFaults {
  hit(point: 'partition-maint:after-detach-before-drop' | 'partition-maint:mid-default-split'): void;
}

export interface MaintObserver {
  op?(table: string, op: 'create' | 'split' | 'detach' | 'drop', result: 'ok' | 'error' | 'locked', seconds: number): void;
  skipped?(table: string, reason: string): void;
}

export interface PartitionInfo {
  name: string;
  lo: number;
  hi: number;
  bytes: number;
}

export interface TableReport {
  table: string;
  ok: boolean;
  created: string[];
  dropped: string[];
  split: { partition: string; rows: number }[];
  skipped: { partition: string; reason: string }[];
  errors: string[];
  partitions: PartitionInfo[];
  defaultRows: number;
  /** End of the contiguous run of partitions starting at the current period (ms), or null if the current is missing. */
  coveredUntil: number | null;
}

export class Locked extends Error {}

const q = (ident: string) => `"${ident.replace(/"/g, '""')}"`;
const iso = (t: number) => new Date(t).toISOString();

export class TableMaintainer {
  constructor(
    private readonly pool: Pool,
    private readonly spec: TableSpec,
    private readonly o: { now: () => number; lockTimeoutMs: number; faults?: MaintFaults; observer?: MaintObserver },
  ) {}

  private get g(): Granularity {
    return this.spec.granularity;
  }
  private get defaultName() {
    return `${this.spec.table}_default`;
  }

  /** Set by the first lock timeout of a pass: the rest of the table's DDL waits for the next pass. */
  private contended = false;

  /**
   * One DDL transaction: the table's advisory lock (else Locked) and lock_timeout. After one lock timeout the table is
   * contended (a long transaction holds it): every further DDL would queue writers behind it again, so the remaining
   * DDL of this pass is skipped (Locked, reason lock_timeout).
   */
  private async ddl<T>(op: 'create' | 'split' | 'detach' | 'drop', fn: (c: PoolClient) => Promise<T>): Promise<T> {
    if (this.contended) throw new Locked('lock_timeout');
    const t0 = performance.now();
    try {
      const out = await withTx(this.pool, async (c) => {
        const got = (await c.query('SELECT pg_try_advisory_xact_lock(hashtext($1)) AS ok', [`ep-partition-maint:${this.spec.table}`])).rows[0].ok;
        if (!got) throw new Locked(`${this.spec.table}: another partition-maint holds it`);
        return fn(c);
      }, { lockTimeoutMs: this.o.lockTimeoutMs });
      this.o.observer?.op?.(this.spec.table, op, 'ok', (performance.now() - t0) / 1000);
      return out;
    } catch (e) {
      this.o.observer?.op?.(this.spec.table, op, e instanceof Locked ? 'locked' : 'error', (performance.now() - t0) / 1000);
      if ((e as { code?: string }).code === '55P03') this.contended = true; // lock_not_available: lock_timeout
      throw e;
    }
  }

  /** Attached partitions (period ones; DEFAULT separately) and detached leftovers named like this table's periods. */
  async inspect(): Promise<{ attached: PartitionInfo[]; hasDefault: boolean; detached: { name: string; lo: number; hi: number }[] } | null> {
    const parent = (await this.pool.query("SELECT relkind FROM pg_class WHERE oid = to_regclass($1)", [this.spec.table])).rows[0];
    if (!parent) return null;
    if (parent.relkind !== 'p') throw new Error(`${this.spec.table} is not a partitioned table`);
    const rows = (await this.pool.query(
      `SELECT c.relname AS name, pg_get_expr(c.relpartbound, c.oid) AS bound, pg_total_relation_size(c.oid)::bigint AS bytes
         FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass($1)`,
      [this.spec.table],
    )).rows;
    const attached: PartitionInfo[] = [];
    let hasDefault = false;
    for (const r of rows) {
      if (r.bound === 'DEFAULT') {
        hasDefault = true;
        continue;
      }
      const p = periodOfName(this.spec.table, this.g, r.name) ?? parseBound(r.bound);
      if (p) attached.push({ name: r.name, lo: p.lo, hi: p.hi, bytes: Number(r.bytes) });
    }
    attached.sort((a, b) => a.lo - b.lo);
    const orphans = (await this.pool.query(
      `SELECT c.relname AS name FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind = 'r' AND NOT c.relispartition AND c.relname LIKE $1 || '\\_p%'`,
      [this.spec.table],
    )).rows;
    const detached = orphans.map((r) => ({ name: r.name as string, ...periodOfName(this.spec.table, this.g, r.name) })).filter((x): x is { name: string; lo: number; hi: number } => x.lo !== undefined);
    return { attached, hasDefault, detached };
  }

  async run(): Promise<TableReport> {
    const r: TableReport = { table: this.spec.table, ok: true, created: [], dropped: [], split: [], skipped: [], errors: [], partitions: [], defaultRows: 0, coveredUntil: null };
    this.contended = false;
    const fail = (what: string, e: unknown) => {
      if (e instanceof Locked) {
        const reason = e.message === 'lock_timeout' ? 'lock_timeout' : 'locked';
        r.skipped.push({ partition: what, reason });
        this.o.observer?.skipped?.(this.spec.table, reason);
      }
      else {
        r.ok = false;
        r.errors.push(`${what}: ${(e as Error).message}`);
      }
    };
    const now = this.o.now();
    let state = await this.inspect();
    if (!state) {
      r.ok = false;
      r.errors.push(`${this.spec.table}: no such table`);
      return r;
    }

    // 1. DEFAULT repair
    if (state.hasDefault) {
      const periods = (await this.pool.query(
        `SELECT extract(epoch FROM date_trunc($1, ${q(this.spec.key)}, 'UTC'))::float8 * 1000 AS lo, count(*)::bigint AS n
           FROM ${q(this.defaultName)} GROUP BY 1 ORDER BY 1`,
        [this.g],
      )).rows.map((x) => ({ lo: Number(x.lo), n: Number(x.n) }));
      for (const p of periods) {
        const name = partitionName(this.spec.table, this.g, p.lo);
        try {
          await this.ddl('split', (c) => this.splitDefault(c, name, p.lo, periodNext(this.g, p.lo)));
          r.split.push({ partition: name, rows: p.n });
        } catch (e) {
          fail(`split ${name}`, e);
        }
      }
      if (periods.length > 0) state = (await this.inspect())!;
    }

    // 2. create ahead: now .. now + premake periods
    let horizon = periodStart(this.g, now);
    for (let i = 0; i < this.spec.premake; i++) horizon = periodNext(this.g, horizon);
    const have = new Set(state.attached.map((p) => p.name));
    const detachedNames = new Set(state.detached.map((p) => p.name));
    for (const p of periodsBetween(this.spec.table, this.g, now, horizon)) {
      if (have.has(p.name)) continue;
      if (detachedNames.has(p.name)) {
        r.skipped.push({ partition: p.name, reason: 'detached_table_in_the_way' });
        this.o.observer?.skipped?.(this.spec.table, 'detached_table_in_the_way');
        continue;
      }
      try {
        await this.ddl('create', (c) => c.query(`CREATE TABLE ${q(p.name)} PARTITION OF ${q(this.spec.table)} FOR VALUES FROM ('${iso(p.lo)}') TO ('${iso(p.hi)}')`));
        r.created.push(p.name);
      } catch (e) {
        fail(`create ${p.name}`, e);
      }
    }

    // 3. retention
    const retentionMs = this.spec.retentionDays * DAY_MS;
    for (const p of state.attached) {
      if (!isExpired(p.hi, now, retentionMs)) continue;
      const blocker = await this.unsafe(this.pool, p.name, p.hi, now);
      if (blocker) {
        r.skipped.push({ partition: p.name, reason: blocker });
        this.o.observer?.skipped?.(this.spec.table, blocker);
        continue;
      }
      try {
        const detached = await this.ddl('detach', async (c) => {
          await c.query(`ALTER TABLE ${q(this.spec.table)} DETACH PARTITION ${q(p.name)}`);
          // the check again, now that nothing can write into it: a row that arrived since the first check wins
          const again = await this.unsafe(c, p.name, p.hi, now);
          if (again) throw new Unsafe(again);
          return true;
        });
        if (detached) {
          this.o.faults?.hit('partition-maint:after-detach-before-drop');
          await this.ddl('drop', (c) => c.query(`DROP TABLE ${q(p.name)}`));
          r.dropped.push(p.name);
        }
      } catch (e) {
        if (e instanceof Unsafe) {
          r.skipped.push({ partition: p.name, reason: e.message });
          this.o.observer?.skipped?.(this.spec.table, e.message);
        } else fail(`retention ${p.name}`, e);
      }
    }
    // leftovers of a pass that died between DETACH and DROP (or a manual DETACH): dropped once expired
    for (const d of state.detached) {
      if (!isExpired(d.hi, now, retentionMs)) {
        r.skipped.push({ partition: d.name, reason: 'detached_not_expired' });
        this.o.observer?.skipped?.(this.spec.table, 'detached_not_expired');
        continue;
      }
      try {
        await this.ddl('drop', (c) => c.query(`DROP TABLE ${q(d.name)}`));
        r.dropped.push(d.name);
      } catch (e) {
        fail(`drop ${d.name}`, e);
      }
    }

    // 4. measure
    const after = (await this.inspect())!;
    r.partitions = after.attached;
    r.defaultRows = after.hasDefault ? Number((await this.pool.query(`SELECT count(*)::bigint AS n FROM ${q(this.defaultName)}`)).rows[0].n) : 0;
    let until: number | null = null;
    const byLo = new Map(after.attached.map((p) => [p.lo, p]));
    for (let lo = periodStart(this.g, now); byLo.has(lo); lo = periodNext(this.g, lo)) until = byLo.get(lo)!.hi;
    r.coveredUntil = until;
    if (!after.hasDefault) r.errors.push(`${this.spec.table}: no DEFAULT partition`);
    return r;
  }

  /** null = safe to drop, else the reason it is not. */
  private async unsafe(c: Pick<Pool, 'query'>, name: string, hi: number, now: number): Promise<string | null> {
    if (this.spec.safety === 'outbox_unpublished') {
      const x = await c.query(`SELECT EXISTS (SELECT 1 FROM ${q(name)} WHERE published_at IS NULL) AS b`);
      return x.rows[0].b ? 'unpublished_rows' : null;
    }
    if (this.spec.safety === 'dlq_unreplayed') {
      const hard = (this.spec.hardRetentionDays ?? this.spec.retentionDays) * DAY_MS;
      if (isExpired(hi, now, hard)) return null; // past the hard limit: dropped even with dead letters not replayed
      const x = await c.query(`SELECT EXISTS (SELECT 1 FROM ${q(name)} WHERE replayed_at IS NULL) AS b`);
      return x.rows[0].b ? 'unreplayed_dead_letters' : null;
    }
    return null;
  }

  private async splitDefault(c: PoolClient, name: string, lo: number, hi: number): Promise<void> {
    const t = q(this.spec.table);
    const d = q(this.defaultName);
    const k = q(this.spec.key);
    await c.query(`ALTER TABLE ${t} DETACH PARTITION ${d}`);
    await c.query(`CREATE TABLE ${q(name)} PARTITION OF ${t} FOR VALUES FROM ('${iso(lo)}') TO ('${iso(hi)}')`);
    await c.query(`INSERT INTO ${t} SELECT * FROM ${d} WHERE ${k} >= $1 AND ${k} < $2`, [iso(lo), iso(hi)]);
    await c.query(`DELETE FROM ${d} WHERE ${k} >= $1 AND ${k} < $2`, [iso(lo), iso(hi)]);
    this.o.faults?.hit('partition-maint:mid-default-split'); // the transaction is still open: a crash rolls all of it back
    await c.query(`ALTER TABLE ${t} ATTACH PARTITION ${d} DEFAULT`);
  }
}

class Unsafe extends Error {}
