// Stage 6 (step 5c, S6-F5): no tenant-scoped SQL bypasses the shard router. Static checks over the source:
//
//   1. no `new Pool(` / `new pg.Pool(` outside packages/pg: every pool comes from createPool (PgBouncer rules, metrics)
//   2. SQL on a tenant table only in the REVIEWED files below, each running it on the tenant's shard (TenantDb, a shard
//      pool, the shard router's scatter); a new file with tenant SQL fails here until it is reviewed and added
//   3. structural guards on the reviewed files: the admin services take TENANT_DB (never the core pool / READ_ROUTER),
//      the notifier store reaches tenant tables only through db (retryFenced / read), the rule engine builds its sharded store
//      whenever a directory is configured
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';
import { TENANT_SCOPED_TABLE_NAMES } from '@eventpulse/shard-router';

const ROOT = resolve(import.meta.dirname, '../../..');
// S6-F6: the tables come from the registry (packages/shard-router/src/tenant-tables.ts); the outbox is excluded: its
// writers (enqueue, the relay) take the caller's shard transaction / pool by construction
const TENANT_TABLES = TENANT_SCOPED_TABLE_NAMES.filter((t) => t !== 'outbox');
const TENANT_SQL = new RegExp(`\\b(FROM|INTO|UPDATE|JOIN)\\s+(${TENANT_TABLES.join('|')})\\b`);

/** file -> how its tenant SQL reaches the tenant's shard */
const REVIEWED: Record<string, string> = {
  'packages/alert-reads/src/index.ts': "Stage 9: every read through the caller's TenantDb (TenantReader.read(tenantId, ...)): admin-api TENANT_DB, query-api the key cache's TenantDb",
  'packages/ssrf-guard/src/audit.ts': 'writeAudit(pool): callers pass the tenant shard pool (notifier store and admin endpoints: db.retryFenced)',
  'packages/tenant-auth/src/index.ts': 'API_KEY_SQL runs through apiKeyReads: api_key_index (directory) -> the tenant shard',
  'packages/tenant-config/src/snapshot.ts': 'SNAPSHOT_SQL through tenantScopedReads (the shard of $1) or on the caller\'s shard transaction',
  'services/admin-api/src/api-keys/api-keys.service.ts': 'TENANT_DB + TenantWriteService (shard tx) + KeyIndex (directory)',
  'services/admin-api/src/common/tenant-write.service.ts': 'the shard transaction: TENANT_DB poolFor(tenantId)',
  'services/admin-api/src/cross-tenant/cross-tenant.controller.ts': 'scatter over every shard (TenantDb.scatter), rows kept on their placement',
  'services/admin-api/src/directory/directory.service.ts': 'createTenant: the row on the shard just placed (router.pool(shard))',
  'services/admin-api/src/endpoints/endpoints.service.ts': 'TENANT_DB read / poolFor + TenantWriteService',
  'services/admin-api/src/limits/limits.service.ts': 'TENANT_DB read + TenantWriteService',
  'services/admin-api/src/rules/rules.service.ts': 'TENANT_DB read + TenantWriteService',
  'services/admin-api/src/tenant-config/tenant-config.service.ts': 'TENANT_DB read + TenantWriteService',
  'services/admin-api/src/usage/usage.service.ts': 'TENANT_DB read (tenant exists)',
  'services/admin-api/src/seed.ts': 'bootstrap seed of the core database (s1); shard-migrator bootstrap places those tenants on s1',
  'services/notifier/src/store.ts': 'TenantDb: poolFor(a.tenant_id) / db.read(tenant, ...); endpoints through their tenant',
  'services/rule-engine/src/action-limiter.ts': 'its query runs on the TenantDb read adapter (main.ts)',
  'services/rule-engine/src/sharded-store.ts': 'one RuleStore per shard pool, rows kept on their placement',
  'services/rule-engine/src/store.ts': 'RuleStore on ONE database: a shard pool (ShardedRuleStore) or the single-database mode',
  'tools/shard-migrator/src/cli.ts': 'bootstrap / keys reconcile: each shard pool of the registry',
  'tools/rebalance-report/src/cli.ts': 'measured rebalance (dev, its own rbm_* tenants): seeds and removes them on their placement shard and reads row sizes there, through ShardRouter.pool',
};

function walk(dir: string, out: string[] = []): string[] {
  for (const name of readdirSync(dir)) {
    if (name === 'node_modules' || name === 'dist') continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else if (p.endsWith('.ts') && !p.endsWith('.spec.ts') && !p.endsWith('.d.ts')) out.push(p);
  }
  return out;
}

const sources = ['services', 'packages', 'tools']
  .flatMap((top) => readdirSync(join(ROOT, top)).map((d) => join(ROOT, top, d, 'src')))
  .filter((d) => {
    try {
      return statSync(d).isDirectory();
    } catch {
      return false;
    }
  })
  .flatMap((d) => walk(d));
const rel = (p: string) => relative(ROOT, p);
const read = (r: string) => readFileSync(join(ROOT, r), 'utf8');

describe('S6-F5 lint: tenant SQL goes through the shard router', () => {
  it('no new Pool( outside packages/pg', () => {
    const bad = sources.filter((p) => !rel(p).startsWith('packages/pg/') && /new\s+(pg\.)?Pool\s*\(/.test(readFileSync(p, 'utf8'))).map(rel);
    expect(bad).toEqual([]);
  });

  it('tenant-table SQL only in reviewed, shard-routed files', () => {
    const found = sources.filter((p) => TENANT_SQL.test(readFileSync(p, 'utf8'))).map(rel).sort();
    const unreviewed = found.filter((f) => !REVIEWED[f]);
    expect(unreviewed, `new tenant SQL: route it through TenantDb (packages/shard-router) and add the file to REVIEWED with how`).toEqual([]);
    const stale = Object.keys(REVIEWED).filter((f) => !found.includes(f));
    expect(stale, 'REVIEWED entries without tenant SQL any more: remove them').toEqual([]);
  });

  it('admin services take TENANT_DB, never the core pool or READ_ROUTER', () => {
    for (const f of Object.keys(REVIEWED).filter((x) => x.startsWith('services/admin-api/src/') && x.endsWith('.service.ts') && !x.includes('directory'))) {
      const s = read(f);
      expect({ f, core: /PG_POOL|READ_ROUTER/.test(s) }).toEqual({ f, core: false });
      if (!f.includes('tenant-write')) expect({ f, tenantDb: /TENANT_DB|TenantWriteService/.test(s) }).toEqual({ f, tenantDb: true });
    }
    expect(read('services/admin-api/src/common/tenant-write.service.ts')).toMatch(/this\.db\.retryFenced\(tenantId, /); // step 6b: the tenant's shard pool, fenced writes retried
  });

  it('notifier store: tenant tables only through poolFor / db (the core pool keeps dlq_meta)', () => {
    const s = read('services/notifier/src/store.ts');
    const coreUses = [...s.matchAll(/this\.pool\.(query|connect)\(([^;]*)/g)].map((m) => m[2]);
    for (const u of coreUses) expect(TENANT_SQL.test(u)).toBe(false);
    expect(s).toMatch(/this\.db\.read\(/);
  });

  it('rule engine: the sharded store whenever a directory is configured; offsets in each shard transaction', () => {
    const main = read('services/rule-engine/src/main.ts');
    expect(main).toMatch(/shardRouter \? new ShardedRuleStore\(/);
    expect(read('services/rule-engine/src/store.ts')).toMatch(/if \(offsets && offsets\.size > 0\) await c\.query\(SAVE_OFFSETS_SQL/);
  });
});
