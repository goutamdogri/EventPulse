// Seed `tenants` (S3-F4) and `api_keys` (S4-F8, sha256 of the key, never the key) from the API keys ingest-api knows:
// API_KEYS=key:tenant,... from the environment, or from services/ingest-api/.env (it includes the freshness prober's
// reserved tenant __probe). Idempotent (ON CONFLICT DO NOTHING). Run: scripts/seed-tenants.sh
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import pg from 'pg';
import { logger } from './log.js';

function apiKeys(): string {
  if (process.env.API_KEYS) return process.env.API_KEYS;
  const f = resolve(import.meta.dirname, '../../ingest-api/.env');
  if (!existsSync(f)) return '';
  const line = readFileSync(f, 'utf8').split('\n').find((l) => l.startsWith('API_KEYS='));
  return line?.slice('API_KEYS='.length).trim().replace(/^["']|["']$/g, '') ?? '';
}

const pairs = apiKeys()
  .split(',')
  .filter(Boolean)
  .map((p) => [p.slice(0, p.indexOf(':')).trim(), p.slice(p.indexOf(':') + 1).trim()] as const)
  .filter(([k, t]) => k && t);
const tenants = [...new Set(pairs.map(([, t]) => t))];
if (tenants.length === 0) {
  logger.error('no tenants: set API_KEYS=key:tenant,... or services/ingest-api/.env');
  process.exit(2);
}
if (!process.env.DATABASE_URL) {
  logger.error('DATABASE_URL is required');
  process.exit(2);
}
const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
await client.connect();
try {
  const r = await client.query('INSERT INTO tenants (tenant_id, name) SELECT t, t FROM unnest($1::text[]) t ON CONFLICT DO NOTHING RETURNING tenant_id', [tenants]);
  logger.info(`tenants: ${tenants.length} known, ${r.rowCount} inserted (${r.rows.map((x) => x.tenant_id).join(', ') || 'none new'})`);
  const hashes = pairs.map(([k]) => createHash('sha256').update(k, 'utf8').digest('hex'));
  const k = await client.query(
    "INSERT INTO api_keys (key_hash, tenant_id, label) SELECT h, t, 'API_KEYS' FROM unnest($1::text[], $2::text[]) AS x(h, t) ON CONFLICT (key_hash) DO NOTHING",
    [hashes, pairs.map(([, t]) => t)],
  );
  logger.info(`api_keys: ${pairs.length} known, ${k.rowCount} inserted (hashed)`);
} finally {
  await client.end();
}
