// Tenant migration harness (Stage 6, steps 6a-6b, S6-F6): a tenant with rows in every tenant table on a source shard, a writer
// loop through the shard router (inserts, updates, deletes), row-by-row snapshots of source and target, and
// tenant-migrator processes on the test databases. Used by tests/migration and the crash matrix.
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { MigrationStore, ShardRouter, TENANT_TABLES, newMigrationId, openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore, Migration, MigrationState } from '@eventpulse/shard-router';
import { spawnService, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';

/** The test databases through PgBouncer (credentials read when first used: importing this file needs no env). */
function cred(): string {
  const db = process.env.DATABASE_URL ? new URL(process.env.DATABASE_URL) : null; // the correctness suite's env
  const user = process.env.POSTGRES_USER ?? (db ? decodeURIComponent(db.username) : undefined);
  const pass = process.env.POSTGRES_PASSWORD ?? (db ? decodeURIComponent(db.password) : undefined);
  if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env) or a DATABASE_URL with credentials');
  return `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
}
export const directoryUrl = () => `postgres://${cred()}@localhost:6432/directory_test`;
export const coreUrl = () => `postgres://${cred()}@localhost:6432/eventpulse_test`;
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const ulid = () => newMigrationId().slice(2);

export interface WriterStats {
  inserts: number;
  updates: number;
  deletes: number;
  errors: number;
  lastError?: string;
  /** latency of each write transaction (ms) */
  latencies: number[];
  /** step 6b: the writer's alert_transitions seqs that are committed and not deleted (what must exist at the end) */
  live: Set<number>;
  /** step 6b: committed write transactions per shard */
  byShard: Record<string, number>;
}

export class MigrationLab {
  readonly dir: DirectoryStore;
  readonly store: MigrationStore;
  readonly router: ShardRouter;
  private readonly tenants: string[] = [];
  private readonly procs: NodeProcess[] = [];
  private readonly migrations: string[] = [];
  private readonly routers: ShardRouter[] = [];

  private constructor() {
    this.dir = openDirectory({ url: directoryUrl(), name: 'it-migration-lab', max: 4 });
    this.store = new MigrationStore(this.dir);
    this.router = new ShardRouter({ directory: this.dir, service: 'it-migration-lab', credentialsFrom: coreUrl(), pollMs: 0, poolMax: 6 });
  }

  static async create(): Promise<MigrationLab> {
    const lab = new MigrationLab();
    await lab.router.start();
    return lab;
  }

  pool(shard: string): pg.Pool {
    return this.router.pool(shard, 'txn');
  }

  /**
   * A tenant placed on `shard` (test data: written straight into the directory) with rows in every tenant table.
   * Its id: `id`, or prefix_<random>.
   */
  async seedTenant(shard: string, transitions = 1_000, prefix = 'mt', id?: string): Promise<string> {
    const t = id ?? `${prefix}_${randomUUID().slice(0, 8)}`;
    this.tenants.push(t);
    await this.dir.q("INSERT INTO tenant_placement (tenant_id, shard_id, epoch, status) VALUES ($1, $2, (SELECT epoch FROM shard_map_epoch), 'active')", [t, shard]);
    await this.router.refresh('manual');
    const p = this.pool(shard);
    const ep = `e_${ulid()}`;
    const rule = `r_${ulid()}`;
    await p.query('INSERT INTO tenants (tenant_id, name) VALUES ($1, $1)', [t]);
    await p.query(`INSERT INTO tenant_config (tenant_id, config, version) VALUES ($1, '{"retention_days": 30, "features": {"beta": true}}', 1)`, [t]);
    await p.query('INSERT INTO tenant_limits (tenant_id, rate_per_s, burst, max_payload_bytes) VALUES ($1, 12.5, 20, 4096)', [t]);
    await p.query("INSERT INTO webhook_endpoints (endpoint_id, tenant_id, url, secret_enc) VALUES ($1, $2, 'https://hooks.example.com/x', '\\x00ff10deadbeef'::bytea)", [ep, t]);
    await p.query('INSERT INTO api_keys (key_hash, tenant_id, label) VALUES ($1, $2, $3)', [randomUUID().replace(/-/g, '').padEnd(64, 'a'), t, 'migration test']);
    await p.query(`INSERT INTO rules (rule_id, tenant_id, endpoint_id, definition) VALUES ($1, $2, $3, '{"name": "r", "window": "1m"}')`, [rule, t, ep]);
    await p.query("INSERT INTO alerts (rule_id, tenant_id, state, alert_id, rule_version, last_window_start) VALUES ($1, $2, 'FIRING', 'a1', 1, now())", [rule, t]);
    await p.query(
      `INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
       SELECT $1, 'a1', g, 'PENDING', $2, timestamptz '2026-12-01 00:00:00+00' + g * interval '1 minute', timestamptz '2026-12-01 00:01:00+00' + g * interval '1 minute', g * 1.5, 100, 'seed'
         FROM generate_series(1, $3::int) g`,
      [rule, t, transitions],
    );
    const action = `a_${ulid()}`;
    await p.query(`INSERT INTO actions (action_id, idempotency_key, tenant_id, rule_id, alert_id, transition, endpoint_id, payload) VALUES ($1, $2, $3, $4, 'a1', 'FIRING', $5, '{"x": [1, 2, 3]}')`, [action, `k_${t}`, t, rule, ep]);
    await p.query("INSERT INTO action_log (idempotency_key, window_start, action_id, endpoint_id, tenant_id, status) VALUES ($1, now(), $2, $3, $4, 'delivered')", [`k_${t}`, action, ep, t]);
    await p.query("INSERT INTO endpoint_breaker_state (endpoint_id, instance, tenant_id, state, cooldown_ms) VALUES ($1, 'n1', $2, 'closed', 1000)", [ep, t]);
    await p.query("INSERT INTO webhook_security_audit (tenant_id, endpoint_id, stage, url, resolved_ips, reason) VALUES ($1, $2, 'register', 'https://x', ARRAY['10.0.0.1'], 'private')", [t, ep]);
    return t;
  }

  /**
   * A writer through the router (the tenant's current placement): inserts alert transitions, updates the config,
   * deletes some of its own earlier rows. Runs until stop(); every committed write is counted.
   */
  writer(tenantId: string, o: { pauseMs?: number; router?: ShardRouter; seqBase?: number } = {}): { stats: WriterStats; stop: () => Promise<void> } {
    const stats: WriterStats = { inserts: 0, updates: 0, deletes: 0, errors: 0, lastError: undefined, latencies: [], live: new Set(), byShard: {} };
    const router = o.router ?? this.router;
    let running = true;
    let seq = o.seqBase ?? 1_000_000;
    const loop = (async () => {
      while (running) {
        const t0 = performance.now();
        try {
          // the counters move only after COMMIT (a fenced attempt is rolled back and run again, with a new seq)
          const done = await router.withTenantTx(tenantId, async (c, shard) => {
            const mySeq = ++seq;
            let updated = false;
            let victim: number | null = null;
            await c.query(
              `INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
               SELECT rule_id, 'w', $2::int, 'FIRING', $1, timestamptz '2026-12-02 00:00:00+00', timestamptz '2026-12-02 00:01:00+00', $2::int, 1, 'writer' FROM rules WHERE tenant_id = $1 LIMIT 1`,
              [tenantId, mySeq],
            );
            if (mySeq % 3 === 0) {
              await c.query("UPDATE tenant_config SET version = version + 1, config = jsonb_set(config, '{retention_days}', to_jsonb($2::int)) WHERE tenant_id = $1", [tenantId, mySeq % 365 || 1]);
              updated = true;
            }
            if (mySeq % 5 === 0 && stats.live.size > 3) {
              const live = [...stats.live];
              victim = live[Math.floor(live.length / 2)];
              await c.query("DELETE FROM alert_transitions WHERE tenant_id = $1 AND alert_id = 'w' AND seq = $2", [tenantId, victim]);
            }
            return { mySeq, updated, victim, shard: shard.shardId };
          });
          stats.inserts++;
          stats.live.add(done.mySeq);
          if (done.updated) stats.updates++;
          if (done.victim !== null) {
            stats.deletes++;
            stats.live.delete(done.victim);
          }
          stats.byShard[done.shard] = (stats.byShard[done.shard] ?? 0) + 1;
          stats.latencies.push(performance.now() - t0);
        } catch (e) {
          stats.errors++;
          stats.lastError = (e as Error).message;
        }
        if (o.pauseMs) await sleep(o.pauseMs);
      }
    })();
    return {
      stats,
      stop: async () => {
        running = false;
        await loop;
      },
    };
  }

  /** Step 6b: another router on the directory (pollMs 0 = it never refreshes on its own: a stale router). */
  async newRouter(name: string, pollMs = 0): Promise<ShardRouter> {
    const r = new ShardRouter({ directory: this.dir, service: `it-migration-${name}`, credentialsFrom: coreUrl(), pollMs, poolMax: 4 });
    await r.start();
    this.routers.push(r);
    return r;
  }

  /** The writer's seqs (alert_id 'w') of the tenant on a shard. */
  async writerSeqs(shard: string, tenantId: string): Promise<number[]> {
    const r = await this.pool(shard).query("SELECT seq FROM alert_transitions WHERE tenant_id = $1 AND alert_id = 'w' ORDER BY seq", [tenantId]);
    return r.rows.map((x) => Number(x.seq));
  }

  async fence(shard: string, tenantId: string): Promise<{ state: string; moved_to: string | null; migration_id: string } | null> {
    return (await this.pool(shard).query('SELECT state, moved_to, migration_id FROM tenant_fence WHERE tenant_id = $1', [tenantId])).rows[0] ?? null;
  }

  async placement(tenantId: string): Promise<string | null> {
    return (await this.dir.q('SELECT shard_id FROM tenant_placement WHERE tenant_id = $1', [tenantId]))[0]?.shard_id ?? null;
  }

  /**
   * Step 6b, after a completed move: the tenant's rows on `target` = the seed rows (tenant_config aside: the writers
   * update it) plus exactly the writers' live seqs; nothing of the tenant left on `source`.
   */
  async checkMoved(tenantId: string, seed: Record<string, string[]>, target: string, writers: WriterStats[]): Promise<{ lost: number; duplicated: number; extra: number; seedMissing: number }> {
    const expected = new Set<number>();
    for (const w of writers) for (const x of w.live) expected.add(x);
    const got = await this.writerSeqs(target, tenantId);
    const gotSet = new Set(got);
    const lost = [...expected].filter((x) => !gotSet.has(x)).length;
    const extra = got.filter((x) => !expected.has(x)).length;
    const duplicated = got.length - gotSet.size;
    const now = await this.snapshot(target, tenantId);
    let seedMissing = 0;
    for (const [t, rows] of Object.entries(seed)) {
      if (t === 'tenant_config') continue;
      const have = new Set(now[t]);
      seedMissing += rows.filter((r) => !have.has(r)).length;
    }
    return { lost, duplicated, extra, seedMissing };
  }

  /** Every row of the tenant on a shard, table by table, in primary key order, as canonical json text. */
  async snapshot(shard: string, tenantId: string): Promise<Record<string, string[]>> {
    const out: Record<string, string[]> = {};
    for (const t of TENANT_TABLES) {
      const r = await this.pool(shard).query(`SELECT to_jsonb(x)::text AS j FROM ${t.table} x WHERE tenant_id = $1 ORDER BY ${t.pk.join(', ')}`, [tenantId]);
      out[t.table] = r.rows.map((x) => x.j);
    }
    return out;
  }

  async counts(shard: string, tenantId: string): Promise<number> {
    const s = await this.snapshot(shard, tenantId);
    return Object.values(s).reduce((n, rows) => n + rows.length, 0);
  }

  /** source vs target: rows missing on the target, rows only on the target (by table). */
  static diff(src: Record<string, string[]>, dst: Record<string, string[]>): { missing: number; extra: number; byTable: Record<string, { missing: number; extra: number }> } {
    let missing = 0;
    let extra = 0;
    const byTable: Record<string, { missing: number; extra: number }> = {};
    for (const t of Object.keys(src)) {
      const a = new Set(src[t]);
      const b = new Set(dst[t] ?? []);
      const m = [...a].filter((x) => !b.has(x)).length;
      const e = [...b].filter((x) => !a.has(x)).length;
      if (m || e) byTable[t] = { missing: m, extra: e };
      missing += m;
      extra += e;
    }
    return { missing, extra, byTable };
  }

  async plan(tenantId: string, target: string): Promise<Migration> {
    const m = await this.store.plan({ tenantId, targetShard: target, createdBy: 'it-migration' });
    this.migrations.push(m.migrationId);
    return m;
  }

  migrator(only: string[], env: Record<string, string> = {}): NodeProcess {
    const p = spawnService('tenant-migrator', 'tenant-migrator', {
      DATABASE_URL: coreUrl(),
      DIRECTORY_URL: directoryUrl(),
      MIGRATOR_ONLY: only.join(','),
      MIGRATION_POLL_MS: '100',
      MIGRATION_LEASE_MS: '3000',
      MIGRATION_RETRY_MS: '500',
      CATCHUP_STABLE_MS: '500',
      CATCHUP_MAX_ROWS: '50', // under a steady writer the lag never stays at 0; VERIFYING tells in-flight keys apart
      MIGRATION_BATCH: '200',
      MIGRATION_SAFETY_PERIOD_MS: '500',
      CUTOVER_MAX_FREEZE_MS: '3000',
      VERIFY_MAX_RETRIES: '3',
      LOG_ENABLED: 'true',
      ...env,
    });
    this.procs.push(p);
    return p;
  }

  async ready(p: NodeProcess): Promise<NodeProcess> {
    await waitHttpReady(p, 30_000);
    return p;
  }

  /** Until the migration satisfies `pred` (or throws after timeoutMs). */
  async waitFor(id: string, pred: (m: Migration) => boolean, timeoutMs = 120_000, what = 'condition'): Promise<Migration> {
    const until = Date.now() + timeoutMs;
    let m = await this.store.get(id);
    while (!pred(m)) {
      if (Date.now() > until) throw new Error(`migration ${id}: ${what} not reached in ${timeoutMs} ms (state ${m.state}, error ${m.error}, progress ${JSON.stringify(m.progress).slice(0, 400)})`);
      await sleep(150);
      m = await this.store.get(id);
    }
    return m;
  }

  waitState(id: string, state: MigrationState, timeoutMs?: number) {
    return this.waitFor(id, (m) => m.state === state, timeoutMs, state);
  }

  waitDone(id: string, timeoutMs = 120_000) {
    return this.waitFor(id, (m) => m.state === 'DONE' || m.state === 'ABORTED', timeoutMs, 'DONE');
  }

  /** DUAL_WRITE and in sync (lag 0 for CATCHUP_STABLE_MS), seen after `since` (ISO time). */
  waitCaughtUp(id: string, timeoutMs?: number, since?: string) {
    return this.waitFor(id, (m) => m.state === 'DUAL_WRITE' && !!m.progress.in_sync_at && (!since || m.progress.in_sync_at > since) && Number(m.progress.lag) === 0, timeoutMs, 'caught up');
  }

  async changelogCount(shard: string, tenantId: string): Promise<number> {
    return Number((await this.pool(shard).query('SELECT count(*) AS n FROM migration_changelog WHERE tenant_id = $1', [tenantId])).rows[0].n);
  }
  async captured(shard: string, tenantId: string): Promise<boolean> {
    return ((await this.pool(shard).query('SELECT 1 FROM migration_capture WHERE tenant_id = $1', [tenantId])).rowCount ?? 0) > 0;
  }

  async stopProcs() {
    await Promise.all(this.procs.map((p) => p.kill()));
    this.procs.length = 0;
  }

  async cleanup() {
    await this.stopProcs();
    await this.dir.q("UPDATE tenant_migrations SET state = 'ABORTED' WHERE migration_id = ANY($1) AND state NOT IN ('DONE', 'ABORTED')", [this.migrations]).catch(() => undefined);
    for (const s of ['s1', 's2', 's3', 's4']) {
      const p = this.pool(s);
      for (const t of [...TENANT_TABLES].reverse()) await p.query(`DELETE FROM ${t.table} WHERE tenant_id = ANY($1)`, [this.tenants]).catch(() => undefined);
      await p.query('DELETE FROM migration_capture WHERE tenant_id = ANY($1)', [this.tenants]).catch(() => undefined);
      await p.query('DELETE FROM migration_changelog WHERE tenant_id = ANY($1)', [this.tenants]).catch(() => undefined);
      await p.query('DELETE FROM tenant_fence WHERE tenant_id = ANY($1)', [this.tenants]).catch(() => undefined);
    }
    for (const r of this.routers) await r.stop().catch(() => undefined);
    await this.dir.q('DELETE FROM tenant_placement WHERE tenant_id = ANY($1)', [this.tenants]).catch(() => undefined);
    await this.router.stop();
    await this.dir.o.pool.end();
  }
}

export const p99 = (xs: number[]) => {
  if (xs.length === 0) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return Math.round(s[Math.min(s.length - 1, Math.floor(s.length * 0.99))] * 10) / 10;
};
