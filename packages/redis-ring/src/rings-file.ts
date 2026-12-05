// Where the ring memberships come from until the shard directory exists (Stage 6, step 5a; step 5b moves them to
// pg-directory's ring_membership with the same shape).
//
// The live file is .run/redis-rings.json (gitignored: shard-migrator rewrites it), created on first use from the
// tracked seed infra/compose/redis/rings.json (3 limiter nodes + spare rl-4, 2 cache nodes + spare cache-3):
//   {
//     "addresses": { "redis-rl-1": "redis://localhost:6401", ... },      node id -> URL as seen from the services
//     "rings": { "limiter": <Membership>, "cache": <Membership> }        packages/hashring Membership, epoch'd
//   }
//
// Changes go through `shard-migrator ring ...` (tools/shard-migrator), which writes epoch + 1 atomically (temp file
// + rename). Every process holding a RingRedis polls the file (RING_POLL_MS) and applies a newer epoch.
//
// Environment (every service with a limiter or cache ring):
//   REDIS_RINGS                 on (default) | off: off = the Stage 5 single nodes (REDIS_URL / REDIS_CACHE_URL)
//   REDIS_RINGS_FILE            default <repo>/.run/redis-rings.json (seeded from infra/compose/redis/rings.json)
//   REDIS_RING_ADDRESSES        node=url,... overrides the file's addresses (tests through Toxiproxy :164xx)
//   REDIS_RING_DB               database on every ring node (default 0; e2e tests 15)
//   RING_STRATEGY               immediate | dual-read (default) | drain
//   RING_DUAL_READ_WINDOW_MS    the reshard window (default 60000)
//   RING_POLL_MS                how often the source is checked (default 2000)
//   RING_SOURCE                 directory | file (step 5b; default directory when the service has a directory URL,
//                               else file): where the memberships come from
import { copyFileSync, existsSync, mkdirSync, readFileSync, renameSync, statSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { validateMembership } from '@eventpulse/hashring';
import type { Membership } from '@eventpulse/hashring';
import type { RedisConfig } from '@eventpulse/redis';
import { RESHARD_STRATEGIES, RingConfigError } from './ring-redis.js';
import type { ReshardStrategy } from './ring-redis.js';

export interface RingsFile {
  addresses: Record<string, string>;
  rings: Record<string, Membership>;
}

const REPO = resolve(dirname(fileURLToPath(import.meta.url)), '../../..'); // packages/redis-ring/{src,dist}
/** The tracked seed: the initial memberships. */
export const SEED_RINGS_FILE = resolve(REPO, 'infra/compose/redis/rings.json');
/** The live file every process follows. */
export const DEFAULT_RINGS_FILE = resolve(REPO, '.run/redis-rings.json');

/** Create `path` from the seed when it does not exist yet (first start, or after `make ring-reset`). */
export function ensureRingsFile(path: string, seed = SEED_RINGS_FILE): void {
  if (existsSync(path)) return;
  mkdirSync(dirname(path), { recursive: true });
  const tmp = `${path}.tmp-${process.pid}`;
  copyFileSync(seed, tmp);
  renameSync(tmp, path);
}

export function parseRingsFile(text: string, where = 'rings file'): RingsFile {
  let raw: unknown;
  try {
    raw = JSON.parse(text);
  } catch (e) {
    throw new RingConfigError(`${where}: not JSON (${(e as Error).message})`);
  }
  const f = raw as Partial<RingsFile>;
  if (!f || typeof f !== 'object' || typeof f.addresses !== 'object' || typeof f.rings !== 'object' || !f.addresses || !f.rings) {
    throw new RingConfigError(`${where}: expected { "addresses": {...}, "rings": {...} }`);
  }
  for (const [id, url] of Object.entries(f.addresses)) {
    if (typeof url !== 'string' || !/^rediss?:\/\//.test(url)) throw new RingConfigError(`${where}: address of ${id} must be a redis:// URL, got ${JSON.stringify(url)}`);
  }
  for (const [name, m] of Object.entries(f.rings)) {
    try {
      validateMembership(m);
    } catch (e) {
      throw new RingConfigError(`${where}: ring ${name}: ${(e as Error).message}`);
    }
    if (m.ringId !== name) throw new RingConfigError(`${where}: ring ${name} has ringId ${m.ringId}`);
    for (const n of m.nodes) if (!f.addresses[n.id]) throw new RingConfigError(`${where}: ring ${name}: node ${n.id} has no address`);
  }
  return f as RingsFile;
}

export function readRingsFile(path: string): RingsFile {
  return parseRingsFile(readFileSync(path, 'utf8'), path);
}

/** Write atomically: a reader sees the old file or the new one, never half of it. */
export function writeRingsFile(path: string, f: RingsFile): void {
  parseRingsFile(JSON.stringify(f), path); // never write what a reader would refuse
  const tmp = `${path}.tmp-${process.pid}`;
  writeFileSync(tmp, `${JSON.stringify(f, null, 2)}\n`);
  renameSync(tmp, path);
}

export function fileVersion(path: string): string | null {
  try {
    const s = statSync(path);
    return `${s.mtimeMs}:${s.size}:${s.ino}`;
  } catch {
    return null;
  }
}

export type RingSourceKind = 'directory' | 'file';

export interface RingsEnvConfig {
  enabled: boolean;
  source: RingSourceKind;
  file: string;
  addressOverrides: Record<string, string>;
  db: number | null;
  strategy: ReshardStrategy;
  windowMs: number;
  pollMs: number;
}

type Env = Record<string, string | undefined>;

function int(env: Env, k: string, d: number, min: number): number {
  const raw = env[k];
  if (raw === undefined || raw === '') return d;
  const v = Number(raw);
  if (!Number.isInteger(v) || v < min) throw new RingConfigError(`${k} must be an integer >= ${min}, got "${raw}"`);
  return v;
}

export function parseAddressList(s: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const pair of s.split(',').map((x) => x.trim()).filter(Boolean)) {
    const i = pair.indexOf('=');
    const url = pair.slice(i + 1);
    if (i <= 0 || !/^rediss?:\/\//.test(url)) throw new RingConfigError(`REDIS_RING_ADDRESSES: expected node=redis://host:port,..., got "${pair}"`);
    out[pair.slice(0, i)] = url;
  }
  return out;
}

export function ringsConfigFromEnv(env: Env = process.env): RingsEnvConfig {
  const on = (env.REDIS_RINGS || 'on').toLowerCase();
  if (!['on', 'off', '1', '0', 'true', 'false'].includes(on)) throw new RingConfigError(`REDIS_RINGS must be on or off, got "${env.REDIS_RINGS}"`);
  const strategy = (env.RING_STRATEGY || 'dual-read') as ReshardStrategy;
  if (!(RESHARD_STRATEGIES as readonly string[]).includes(strategy)) throw new RingConfigError(`RING_STRATEGY must be one of ${RESHARD_STRATEGIES.join(', ')}, got "${strategy}"`);
  const dbRaw = env.REDIS_RING_DB;
  const db = dbRaw === undefined || dbRaw === '' ? null : int(env, 'REDIS_RING_DB', 0, 0);
  if (db !== null && db > 15) throw new RingConfigError(`REDIS_RING_DB must be 0-15, got "${dbRaw}"`);
  const source = (env.RING_SOURCE || 'directory') as RingSourceKind;
  if (source !== 'directory' && source !== 'file') throw new RingConfigError(`RING_SOURCE must be directory or file, got "${env.RING_SOURCE}"`);
  return {
    enabled: ['on', '1', 'true'].includes(on),
    source,
    file: env.REDIS_RINGS_FILE || DEFAULT_RINGS_FILE,
    addressOverrides: parseAddressList(env.REDIS_RING_ADDRESSES ?? ''),
    db,
    strategy,
    windowMs: int(env, 'RING_DUAL_READ_WINDOW_MS', 60_000, 0),
    pollMs: int(env, 'RING_POLL_MS', 2_000, 50),
  };
}

/**
 * The connection of a node: the base config of the use (its timeouts) with the node's URL (override first, then the
 * file) and the ring database. Resolved on every call, so an address added to the file later is found.
 */
export function nodeConfigResolver(base: RedisConfig, cfg: RingsEnvConfig, addresses: () => Record<string, string>): (node: string) => RedisConfig {
  return (node) => {
    const url = cfg.addressOverrides[node] ?? addresses()[node];
    if (!url) throw new RingConfigError(`ring node ${node} has no address (rings file or REDIS_RING_ADDRESSES)`);
    const u = new URL(url);
    if (cfg.db !== null) u.pathname = `/${cfg.db}`;
    const db = Number(u.pathname.replace(/^\//, '') || 0);
    return { ...base, mode: 'standalone', url: u.toString(), db, viaToxiproxy: false };
  };
}
