// The shard map as a router holds it (Stage 6, step 5b, S6-F5).

export const SHARD_STATES = ['active', 'draining', 'spare', 'retired'] as const;
export type ShardState = (typeof SHARD_STATES)[number];

export interface ShardInfo {
  shardId: string;
  /** PgBouncer DSN, transaction pool (no credentials: the router adds its service's). */
  dsnTxn: string;
  dsnSession: string;
  dsnReplica: string | null;
  weight: number;
  state: ShardState;
}

export interface Placement {
  tenantId: string;
  shardId: string;
  /** Map epoch when this placement became effective. */
  epoch: number;
  status: 'active' | 'migrating';
}

export interface Override {
  tenantId: string;
  shardId: string;
  reason: string;
  createdBy: string;
}

/** The whole directory map, as one query set reads it. */
export interface RawMap {
  epoch: number;
  shards: ShardInfo[];
  placements: Placement[];
  overrides: Override[];
}

export class DirectoryUnavailableError extends Error {
  readonly code = 'directory_unavailable';
  constructor(message: string, readonly cause?: unknown) {
    super(message);
    this.name = 'DirectoryUnavailableError';
  }
}

/** The tenant has no placement (not created, or created before step 5c's initial placement). */
export class NotPlacedError extends Error {
  readonly code = 'not_placed';
  constructor(readonly tenantId: string) {
    super(`tenant ${tenantId} has no shard placement`);
    this.name = 'NotPlacedError';
  }
}

export class UnknownShardError extends Error {
  readonly code = 'unknown_shard';
  constructor(readonly shardId: string) {
    super(`shard ${shardId} is not in the directory`);
    this.name = 'UnknownShardError';
  }
}

export class DirectoryConflictError extends Error {
  readonly code = 'conflict';
  constructor(message: string) {
    super(message);
    this.name = 'DirectoryConflictError';
  }
}

/** pg errors that mean "the directory cannot be reached" (connection, admin shutdown, PgBouncer), not a bad query. */
export function isUnavailable(e: unknown): boolean {
  const code = (e as { code?: string })?.code ?? '';
  const msg = String((e as Error)?.message ?? e);
  if (/^(08|57P0[1-3]|53300)/.test(code)) return true; // connection exception, admin/crash shutdown, too many connections
  if (/^(ECONNREFUSED|ECONNRESET|ETIMEDOUT|EHOSTUNREACH|ENOTFOUND|EPIPE)$/.test(code)) return true;
  return /Connection terminated|connection timeout|timeout exceeded when trying to connect|Query read timeout|server conn crashed|no more connections allowed|pgbouncer cannot connect|query_wait_timeout|server login retry|Client has encountered a connection error/i.test(msg);
}
