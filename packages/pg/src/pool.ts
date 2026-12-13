// The one place that builds a pg.Pool (Stage 6, step 1, S6-F3). Every service connects through PgBouncer in
// transaction mode, which changes what a connection may carry:
//
//   - NO startup parameters. node-postgres sends statement_timeout, lock_timeout, idle_in_transaction_session_timeout
//     and `options` in the startup packet; PgBouncer refuses unknown ones ("unsupported startup parameter"). The
//     options type below does not even accept them. application_name is fine: PgBouncer tracks it per client.
//   - NO session state. A plain `SET x = y` lands on whichever server connection the statement got and leaks to the
//     next client of that connection. Timeouts for a transaction: withTx(..., { statementTimeoutMs }) issues
//     `SET LOCAL`, which ends with the transaction. A timeout for single statements outside a transaction:
//     queryTimeoutMs, enforced by the client (node-postgres query_timeout); PgBouncer's query_timeout (30 s) is the
//     server-side backstop.
//   - Session features (session advisory locks, LISTEN) only on a pool of kind 'session' built from the session URL
//     (PgBouncer <db>_session entry, pool_mode=session; see sessionUrl()).

import pg from 'pg';
import type { Pool, PoolClient } from 'pg';
import { getLogger } from '@eventpulse/logger';

export type PoolKind = 'txn' | 'session';

export interface PoolOptions {
  url: string;
  /** application_name (shown by pg_stat_activity and PgBouncer SHOW CLIENTS); truncated to 63 bytes. */
  name: string;
  /** 'txn' (default): request traffic. 'session': advisory-lock leadership, LISTEN. */
  kind?: PoolKind;
  /** Max clients of this pool (default 4 for txn, 2 for session). */
  max?: number;
  /** Client-side timeout of every query of this pool (0 / undefined = none). */
  queryTimeoutMs?: number;
  connectionTimeoutMillis?: number;
  idleTimeoutMillis?: number;
  /** Idle client errors (a server going away) are reported here instead of crashing the process. */
  onIdleError?: (e: Error) => void;
}

/** Startup parameters PgBouncer refuses or silently drops; createPool throws if a caller smuggles one in. */
export const FORBIDDEN_STARTUP_OPTIONS = ['statement_timeout', 'lock_timeout', 'idle_in_transaction_session_timeout', 'options', 'query_timeout_server'] as const;

export function poolConfig(o: PoolOptions): pg.PoolConfig {
  for (const k of FORBIDDEN_STARTUP_OPTIONS) {
    if (k in (o as unknown as Record<string, unknown>)) throw new Error(`createPool(${o.name}): "${k}" is a startup parameter PgBouncer refuses; use withTx({ statementTimeoutMs }) or queryTimeoutMs`);
  }
  if (!o.url) throw new Error(`createPool(${o.name}): url is required`);
  const kind = o.kind ?? 'txn';
  const cfg: pg.PoolConfig = {
    connectionString: o.url,
    max: o.max ?? (kind === 'session' ? 2 : 4),
    connectionTimeoutMillis: o.connectionTimeoutMillis ?? 3_000,
    idleTimeoutMillis: o.idleTimeoutMillis ?? 30_000,
    application_name: truncateUtf8(kind === 'session' ? `${o.name}:session` : o.name, 63),
  };
  if (o.queryTimeoutMs && o.queryTimeoutMs > 0) cfg.query_timeout = o.queryTimeoutMs;
  return cfg;
}

export function createPool(o: PoolOptions): Pool {
  const pool = new pg.Pool(poolConfig(o));
  const onErr = o.onIdleError ?? ((e: Error) => getLogger().error({ pool: o.name, err: e }, `[pg ${o.name}] idle client error: ${e.message}`));
  pool.on('error', onErr);
  return pool;
}

export interface TxOptions {
  /** SET LOCAL statement_timeout for this transaction (ms; 0 = no limit). */
  statementTimeoutMs?: number;
  /** SET LOCAL lock_timeout for this transaction (ms). */
  lockTimeoutMs?: number;
  /** BEGIN ISOLATION LEVEL ... (default: the server default, READ COMMITTED). */
  isolation?: 'READ COMMITTED' | 'REPEATABLE READ' | 'SERIALIZABLE';
}

/** `SET LOCAL <name> = <ms>`: SET takes no bind parameters, so the value is validated and inlined. */
export function setLocalSql(name: 'statement_timeout' | 'lock_timeout', ms: number): string {
  if (!Number.isInteger(ms) || ms < 0 || ms > 2_147_483_647) throw new Error(`${name}: invalid value ${ms}`);
  return `SET LOCAL ${name} = ${ms}`;
}

/** BEGIN + the SET LOCAL statements of opts, on an already checked-out client. */
export async function beginTx(c: PoolClient | pg.Client, opts: TxOptions = {}): Promise<void> {
  await c.query(opts.isolation ? `BEGIN ISOLATION LEVEL ${opts.isolation}` : 'BEGIN');
  if (opts.statementTimeoutMs !== undefined) await c.query(setLocalSql('statement_timeout', opts.statementTimeoutMs));
  if (opts.lockTimeoutMs !== undefined) await c.query(setLocalSql('lock_timeout', opts.lockTimeoutMs));
}

/**
 * Run fn in one transaction on a client of pool: BEGIN (+ SET LOCAL timeouts), fn, COMMIT; ROLLBACK on error. A
 * client whose ROLLBACK fails (connection gone) is destroyed instead of being returned to the pool.
 */
export async function withTx<T>(pool: Pool, fn: (c: PoolClient) => Promise<T>, opts: TxOptions = {}): Promise<T> {
  const c = await pool.connect();
  let broken = false;
  try {
    await beginTx(c, opts);
    const out = await fn(c);
    await c.query('COMMIT');
    return out;
  } catch (e) {
    try {
      await c.query('ROLLBACK');
    } catch {
      broken = true;
    }
    throw e;
  } finally {
    c.release(broken);
  }
}

function truncateUtf8(s: string, maxBytes: number): string {
  if (Buffer.byteLength(s) <= maxBytes) return s;
  let out = s;
  while (Buffer.byteLength(out) > maxBytes) out = out.slice(0, -1);
  return out;
}
