// API keys of the public APIs (S4-F8 table api_keys; managed here since S5-F6): /v1/admin/tenants/:t/api-keys.
//
//   POST          { label? } -> a new key, returned ONCE (only its sha256 is stored)
//   GET           the tenant's keys: hash prefix, label, created_at, revoked_at (never the key)
//   DELETE :hash  revoke (revoked_at = now()); idempotent for an already revoked key (no new event)
//
// Every create / revoke emits config.changed kind api_key (entity_id = key hash, deleted on revoke), so the
// services' auth caches (packages/tenant-auth) can drop a revoked key at once instead of after AUTH_CACHE_TTL_MS.
import { TENANT_DB, adminRead } from '../common/reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { DirectoryService, viaHttp } from '../directory/directory.service.js';
import { createHash, randomBytes } from 'node:crypto';
import { Inject, Injectable, NotFoundException } from '@nestjs/common';
import { invalid, isPlainObject } from '../common/http.js';
import { TenantWriteService } from '../common/tenant-write.service.js';
import { meta } from '../endpoints/endpoints.service.js';
import type { WriteMeta } from '../endpoints/endpoints.service.js';
import { logger } from '../log.js';

export const KEY_HASH_RE = /^[0-9a-f]{64}$/;
export const generateApiKey = () => `epk_${randomBytes(32).toString('base64url')}`;
const sha256 = (s: string) => createHash('sha256').update(s, 'utf8').digest('hex');

export interface ApiKeyView {
  key_hash: string;
  tenant_id: string;
  label: string | null;
  created_at: string;
  revoked_at: string | null;
}

const view = (r: Record<string, unknown>): ApiKeyView => ({
  key_hash: r.key_hash as string,
  tenant_id: r.tenant_id as string,
  label: (r.label as string | null) ?? null,
  created_at: (r.created_at as Date).toISOString(),
  revoked_at: r.revoked_at ? (r.revoked_at as Date).toISOString() : null,
});

// S6-F5 (step 5c): with shards, a key is two rows: api_key_index in the directory (hash -> tenant, global: how ingest
// and query find the tenant) and api_keys on the tenant's shard (label, revocation, read by the lookup).
//   create  index row FIRST (the key is unusable until its shard row exists), then the shard row; a failed shard write
//           removes the index row again (a crash leaves an orphan: shard-migrator keys reconcile removes it after 10 min)
//   revoke  the shard row first (the lookup reads it: the key stops working at its commit), then the index
// Drift is repaired by shard-migrator keys reconcile (a revocation always wins).
@Injectable()
export class ApiKeysService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    private readonly writer: TenantWriteService,
    private readonly dir: DirectoryService,
  ) {}

  /** The key index when tenant rows are sharded (null on the single-database setup). */
  private get index() {
    return this.db.sharded ? (this.dir.store?.keys ?? null) : null;
  }

  async list(tenantId: string): Promise<{ tenant_id: string; api_keys: ApiKeyView[] }> {
    const t = await this.db.read(tenantId, 'SELECT 1 FROM tenants WHERE tenant_id = $1', [tenantId], { route: 'api_keys.tenant_exists', class: adminRead(), primaryOnEmpty: true });
    if (t.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
    const r = await this.db.read(tenantId, 'SELECT * FROM api_keys WHERE tenant_id = $1 ORDER BY created_at, key_hash', [tenantId], { route: 'api_keys.list', class: adminRead() });
    return { tenant_id: tenantId, api_keys: r.rows.map(view) };
  }

  async create(tenantId: string, body: unknown): Promise<ApiKeyView & WriteMeta & { api_key: string }> {
    const b = body === undefined || body === null ? {} : body;
    if (!isPlainObject(b)) throw invalid([{ path: '', message: 'must be a JSON object' }]);
    const extra = Object.keys(b).filter((k) => k !== 'label');
    if (extra.length) throw invalid(extra.map((k) => ({ path: k, message: 'unknown field' })));
    if (b.label !== undefined && b.label !== null && (typeof b.label !== 'string' || b.label.length > 128)) throw invalid([{ path: 'label', message: 'a string of at most 128 characters' }]);
    const key = generateApiKey();
    const hash = sha256(key);
    await this.db.shardOf(tenantId); // 404 for an unknown tenant before anything is written
    const index = this.index;
    if (index) await viaHttp(() => index.add(hash, tenantId));
    try {
      const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
        const r = await tx.query('INSERT INTO api_keys (key_hash, tenant_id, label) VALUES ($1, $2, $3) RETURNING *', [hash, tenantId, (b.label as string | undefined) ?? null]);
        const v = view(r.rows[0]);
        await emit({ kind: 'api_key', entityId: v.key_hash, entityVersion: 1, entity: { ...v } });
        return v;
      });
      return { ...result, api_key: key, ...meta(events[0]) };
    } catch (e) {
      await index?.remove(hash).catch(() => undefined); // the reconciler removes it otherwise
      throw e;
    }
  }

  async revoke(tenantId: string, hash: string): Promise<ApiKeyView & Partial<WriteMeta>> {
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      const r = KEY_HASH_RE.test(hash) ? await tx.query('SELECT * FROM api_keys WHERE tenant_id = $1 AND key_hash = $2 FOR UPDATE', [tenantId, hash]) : { rows: [] };
      if (!r.rows[0]) throw new NotFoundException(`unknown api key ${hash}`);
      if (r.rows[0].revoked_at) return view(r.rows[0]); // already revoked: nothing changes, nothing to announce
      const u = await tx.query('UPDATE api_keys SET revoked_at = now() WHERE key_hash = $1 RETURNING *', [hash]);
      const v = view(u.rows[0]);
      await emit({ kind: 'api_key', entityId: hash, entityVersion: 2, deleted: true, entity: { ...v } });
      return v;
    });
    // the index second: the key stopped working at the shard commit (the lookup reads the shard row); a failure here is
    // drift the reconciler finishes, so it is logged and the revocation still succeeds
    await this.index?.revoke(hash).catch((e: unknown) => logger.error(`[api-keys] api_key_index revoke of ${hash.slice(0, 12)}... failed (${(e as Error).message}): shard-migrator keys reconcile finishes it`));
    return events[0] ? { ...result, ...meta(events[0]) } : result;
  }
}
