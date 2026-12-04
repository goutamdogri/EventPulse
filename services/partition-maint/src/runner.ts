// A pass over every database and every table spec of its role (Stage 6, step 3b, S6-F1). Passes never overlap; a
// failure of one table or database never stops the others.

import type { Pool } from 'pg';
import { createPool } from '@eventpulse/pg';
import type { DbTarget, MaintConfig } from './config.js';
import { TableMaintainer } from './maint.js';
import type { MaintFaults, TableReport } from './maint.js';
import type { MaintMetrics } from './metrics.js';

export interface DbReport {
  db: string;
  ok: boolean;
  at: string;
  tables: TableReport[];
  error?: string;
}

export class Runner {
  readonly pools = new Map<string, Pool>();
  private running: Promise<DbReport[]> | null = null;
  private timer?: NodeJS.Timeout;
  last: DbReport[] = [];
  private readonly knownBytes = new Map<string, Set<string>>();

  constructor(
    private readonly cfg: MaintConfig,
    private readonly metrics: MaintMetrics,
    private readonly faults: MaintFaults,
    private readonly log: (line: string) => void,
  ) {
    for (const d of cfg.databases) this.pools.set(d.id, createPool({ url: d.url, name: `partition-maint:${d.id}`, max: 2, onIdleError: () => undefined }));
  }

  now = (): number => this.cfg.fixedNow ?? Date.now();

  start(): void {
    void this.runOnce();
    this.timer = setInterval(() => void this.runOnce(), this.cfg.intervalMs);
  }

  async stop(): Promise<void> {
    clearInterval(this.timer);
    await this.running?.catch(() => undefined);
    await Promise.all([...this.pools.values()].map((p) => p.end().catch(() => undefined)));
  }

  /** One pass; a pass already running is awaited instead of starting a second one. */
  runOnce(): Promise<DbReport[]> {
    if (!this.running) {
      this.running = this.pass().finally(() => {
        this.running = null;
      });
    }
    return this.running;
  }

  private async pass(): Promise<DbReport[]> {
    const out: DbReport[] = [];
    for (const d of this.cfg.databases) out.push(await this.passDb(d));
    this.last = out;
    return out;
  }

  private async passDb(d: DbTarget): Promise<DbReport> {
    const pool = this.pools.get(d.id)!;
    const rep: DbReport = { db: d.id, ok: true, at: new Date().toISOString(), tables: [] };
    const m = this.metrics;
    for (const spec of this.cfg.specs.filter((s) => s.roles.some((r) => d.roles.includes(r)))) {
      const t = new TableMaintainer(pool, spec, {
        now: this.now,
        lockTimeoutMs: this.cfg.lockTimeoutMs,
        faults: this.faults,
        observer: {
          op: (table, op, result, s) => {
            m.ops.inc({ db: d.id, table, op, result });
            m.ddlSeconds.observe({ op }, s);
          },
          skipped: (table, reason) => m.skipped.inc({ db: d.id, table, reason }),
        },
      });
      try {
        const tr = await t.run();
        rep.tables.push(tr);
        if (!tr.ok) rep.ok = false;
        this.record(d.id, tr);
        for (const l of [...tr.created.map((n) => `created ${n}`), ...tr.dropped.map((n) => `dropped ${n}`), ...tr.split.map((s) => `moved ${s.rows} rows out of DEFAULT into ${s.partition}`), ...tr.errors])
          this.log(`[partition-maint] ${d.id} ${spec.table}: ${l}`);
      } catch (e) {
        rep.ok = false;
        rep.tables.push({ table: spec.table, ok: false, created: [], dropped: [], split: [], skipped: [], errors: [(e as Error).message], partitions: [], defaultRows: 0, coveredUntil: null });
        this.log(`[partition-maint] ${d.id} ${spec.table}: ${(e as Error).message}`);
      }
    }
    m.runs.inc({ db: d.id, result: rep.ok ? 'ok' : 'error' });
    if (rep.ok) m.lastSuccess.set({ db: d.id }, Date.now() / 1000);
    return rep;
  }

  private record(db: string, tr: TableReport) {
    const m = this.metrics;
    const labels = { db, table: tr.table };
    m.count.set(labels, tr.partitions.length);
    m.defaultRows.set(labels, tr.defaultRows);
    m.coverage.set(labels, tr.coveredUntil === null ? 0 : Math.max(0, (tr.coveredUntil - this.now()) / 1000));
    for (const s of tr.split) m.moved.inc(labels, s.rows);
    const key = `${db}/${tr.table}`;
    const before = this.knownBytes.get(key) ?? new Set<string>();
    const now = new Set(tr.partitions.map((p) => p.name));
    for (const gone of before) if (!now.has(gone)) m.bytes.remove({ db, table: tr.table, partition: gone });
    for (const p of tr.partitions) m.bytes.set({ db, table: tr.table, partition: p.name }, p.bytes);
    this.knownBytes.set(key, now);
  }
}
