// Shard router environment and the bootstrap shard registry (Stage 6, step 5b).
//
//   DIRECTORY_URL       pg-directory through PgBouncer (default: derived from DATABASE_URL, packages/pg
//                       directoryUrlFromEnv: database "directory", or "directory_test" for a test database)
//   SHARD_MAP_POLL_MS   how often the map epoch is checked (default 5000; the event is the fast path)
import { directoryUrlFromEnv } from '@eventpulse/pg';
import type { ShardInfo } from './types.js';
import { configError } from '@eventpulse/lifecycle';

export interface ShardMapEnvConfig {
  directoryUrl?: string;
  pollMs: number;
}

export function shardMapConfigFromEnv(env: NodeJS.ProcessEnv = process.env): ShardMapEnvConfig {
  const raw = env.SHARD_MAP_POLL_MS;
  const pollMs = raw === undefined || raw === '' ? 5_000 : Number(raw);
  if (!Number.isInteger(pollMs) || pollMs < 100) configError(`SHARD_MAP_POLL_MS must be an integer >= 100, got "${raw}"`);
  return { directoryUrl: directoryUrlFromEnv(env), pollMs };
}

/**
 * The compose deployment's shards, as the directory registers them (shard-migrator shards seed): s1 is the core
 * database (with its replica), s2 and s3 take tenants, s4 is the spare. DSNs through PgBouncer, no credentials.
 */
export function defaultShards(env: 'dev' | 'test', host = 'localhost:6432'): ShardInfo[] {
  const t = env === 'test' ? '_test' : '';
  const core = env === 'test' ? 'eventpulse_test' : 'eventpulse';
  const shard = (n: number, state: ShardInfo['state']): ShardInfo => ({
    shardId: `s${n}`,
    dsnTxn: `postgres://${host}/shard${n}${t}`,
    dsnSession: `postgres://${host}/shard${n}${t}_session`,
    dsnReplica: null,
    weight: 1,
    state,
  });
  return [
    { shardId: 's1', dsnTxn: `postgres://${host}/${core}`, dsnSession: `postgres://${host}/${core}_session`, dsnReplica: `postgres://${host}/${core}_ro`, weight: 1, state: 'active' },
    shard(2, 'active'),
    shard(3, 'active'),
    shard(4, 'spare'),
  ];
}
