import { configError } from '@eventpulse/lifecycle';
// Redis connection config from the environment (Stage 5, step 0). Pure: no I/O, fully unit tested.
//
// One prefix per Redis a service talks to, so the same parser serves both deployments:
//   REDIS_*         "ep-main" (idempotency keys, limiter buckets, rule eval state)       noeviction, Sentinel
//   REDIS_CACHE_*   redis-cache (config cache L2, S5-F5)                                 allkeys-lru, standalone
//
//   <P>_MODE                   standalone (default) | sentinel
//   <P>_URL                    standalone: redis://host:port/db                       (default redis://localhost:6379)
//   <P>_SENTINELS              sentinel: host:port,...                                (default localhost:26379-26381)
//   <P>_SENTINEL_NAME          sentinel: the monitored group                          (default ep-main)
//   <P>_DB                     sentinel: database number (standalone takes it from the URL path)
//   <P>_NAT_MAP                sentinel: from=to,... e.g. redis:6379=localhost:6379. Sentinel hands out the
//                              addresses the data nodes announce (container names); services on the host need them
//                              mapped to the published ports. Default: the docker-compose.runtime.yml mapping.
//   <P>_VIA_TOXIPROXY          sentinel: 1 = use <P>_TOXIPROXY_NAT_MAP instead (both data nodes behind Toxiproxy,
//                              so a fault still applies after a failover; R3/R4)
//   <P>_COMMAND_TIMEOUT_MS     hot-path budget per command (default 50; the limiter sets its own, S5-F4)
//   <P>_CONNECT_TIMEOUT_MS     default 1000
//   <P>_BACKGROUND_COMMAND_TIMEOUT_MS   background profile budget (default 2000)

export type RedisMode = 'standalone' | 'sentinel';

export interface HostPort {
  host: string;
  port: number;
}

export interface RedisConfig {
  mode: RedisMode;
  /** standalone only */
  url: string;
  sentinels: HostPort[];
  sentinelName: string;
  db: number;
  natMap: Record<string, HostPort>;
  viaToxiproxy: boolean;
  commandTimeoutMs: number;
  connectTimeoutMs: number;
  backgroundCommandTimeoutMs: number;
}

export const DEFAULT_SENTINELS = 'localhost:26379,localhost:26380,localhost:26381';
export const DEFAULT_NAT_MAP = 'redis:6379=localhost:6379,redis-replica:6379=localhost:6380';
export const DEFAULT_TOXIPROXY_NAT_MAP = 'redis:6379=localhost:16379,redis-replica:6379=localhost:16380';

type Env = Record<string, string | undefined>;

export function parseHostPort(s: string, what = 'address'): HostPort {
  const m = s.trim().match(/^([A-Za-z0-9_.-]+|\[[0-9a-fA-F:]+\]):(\d{1,5})$/);
  const port = m ? Number(m[2]) : NaN;
  if (!m || port < 1 || port > 65535) configError(`Bad ${what} "${s}": expected host:port`);
  return { host: m[1].replace(/^\[|\]$/g, ''), port };
}

export function parseHostPortList(s: string, what = 'address'): HostPort[] {
  const list = s.split(',').map((x) => x.trim()).filter(Boolean).map((x) => parseHostPort(x, what));
  if (list.length === 0) configError(`Empty ${what} list`);
  return list;
}

/** "redis:6379=localhost:6379,..." -> { "redis:6379": {host: "localhost", port: 6379}, ... } (the ioredis natMap shape). */
export function parseNatMap(s: string): Record<string, HostPort> {
  const out: Record<string, HostPort> = {};
  for (const pair of s.split(',').map((x) => x.trim()).filter(Boolean)) {
    const i = pair.indexOf('=');
    if (i <= 0) configError(`Bad NAT_MAP entry "${pair}": expected from_host:port=to_host:port`);
    const from = parseHostPort(pair.slice(0, i), 'NAT_MAP source');
    out[`${from.host}:${from.port}`] = parseHostPort(pair.slice(i + 1), 'NAT_MAP target');
  }
  return out;
}

function int(env: Env, name: string, def: number, min: number, max = Number.MAX_SAFE_INTEGER): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return def;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) configError(`${name} must be an integer in [${min}, ${max}], got "${raw}"`);
  return n;
}

function bool(env: Env, name: string): boolean {
  const raw = (env[name] ?? '').toLowerCase();
  if (raw === '' || raw === '0' || raw === 'false' || raw === 'no') return false;
  if (raw === '1' || raw === 'true' || raw === 'yes') return true;
  configError(`${name} must be a boolean (1/0/true/false), got "${env[name]}"`);
}

export function redisConfigFromEnv(env: Env = process.env, prefix = 'REDIS', defaults: { url?: string } = {}): RedisConfig {
  const p = (k: string) => `${prefix}_${k}`;
  const mode = (env[p('MODE')] || 'standalone') as RedisMode;
  if (mode !== 'standalone' && mode !== 'sentinel') configError(`${p('MODE')} must be standalone or sentinel, got "${mode}"`);
  const url = env[p('URL')] || defaults.url || 'redis://localhost:6379';
  let urlDb = 0;
  try {
    const path = new URL(url).pathname.replace(/^\//, '');
    urlDb = path ? Number(path) : 0;
  } catch {
    configError(`${p('URL')} is not a URL: "${url}"`);
  }
  if (!Number.isInteger(urlDb) || urlDb < 0 || urlDb > 15) configError(`${p('URL')} database must be 0-15, got "${url}"`);
  const viaToxiproxy = bool(env, p('VIA_TOXIPROXY'));
  const natRaw = viaToxiproxy ? env[p('TOXIPROXY_NAT_MAP')] || DEFAULT_TOXIPROXY_NAT_MAP : env[p('NAT_MAP')] || DEFAULT_NAT_MAP;
  return {
    mode,
    url,
    sentinels: parseHostPortList(env[p('SENTINELS')] || DEFAULT_SENTINELS, p('SENTINELS')),
    sentinelName: env[p('SENTINEL_NAME')] || 'ep-main',
    db: mode === 'sentinel' ? int(env, p('DB'), 0, 0, 15) : urlDb,
    natMap: parseNatMap(natRaw),
    viaToxiproxy,
    commandTimeoutMs: int(env, p('COMMAND_TIMEOUT_MS'), 50, 1),
    connectTimeoutMs: int(env, p('CONNECT_TIMEOUT_MS'), 1000, 1),
    backgroundCommandTimeoutMs: int(env, p('BACKGROUND_COMMAND_TIMEOUT_MS'), 2000, 1),
  };
}

/** Where this config points, for logs and /debug/stats (never a password). */
export function describeRedis(cfg: RedisConfig): string {
  if (cfg.mode === 'standalone') {
    try {
      const u = new URL(cfg.url);
      return `standalone ${u.host}/${cfg.db}`;
    } catch {
      return 'standalone (bad url)';
    }
  }
  return `sentinel ${cfg.sentinelName}@${cfg.sentinels.map((s) => `${s.host}:${s.port}`).join(',')}/${cfg.db}${cfg.viaToxiproxy ? ' via toxiproxy' : ''}`;
}
