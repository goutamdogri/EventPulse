// Client-side Redis metrics shared by every service (Stage 5, step 0). Label `client` names the use
// (idempotency, limiter, cache, rule-state...), so one process with several clients stays readable.
//
//   ep_redis_command_duration_seconds{client,command}   every command, measured at the client (includes queueing
//                                                       in the socket and the network round trip)
//   ep_redis_errors_total{client,kind}                  kind = timeout | conn | readonly | noscript | other
//   ep_redis_role_changes_total{client}                 the client reconnected to a DIFFERENT node than before
//                                                       (a Sentinel failover it followed)
//   ep_redis_client_ready{client}                       1 while the connection is ready

import { Counter, Gauge, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export type RedisErrorKind = 'timeout' | 'conn' | 'readonly' | 'noscript' | 'other';

/** Classify a Redis client error (by message: ioredis does not give these distinct classes). */
export function classifyRedisError(e: unknown): RedisErrorKind {
  const msg = e instanceof Error ? e.message : String(e);
  if (/Command timed out/i.test(msg)) return 'timeout';
  if (/^READONLY/.test(msg)) return 'readonly';
  if (/^NOSCRIPT/.test(msg)) return 'noscript';
  if (/ECONNREFUSED|ECONNRESET|ETIMEDOUT|EPIPE|ENOTFOUND|EHOSTUNREACH|Connection is closed|Stream isn't writeable|enableOfflineQueue|connect ETIMEDOUT|All sentinels are unreachable|MaxRetriesPerRequest/i.test(msg)) return 'conn';
  return 'other';
}

export class RedisMetrics {
  readonly commandDuration: Histogram<string>;
  readonly errors: Counter<string>;
  readonly roleChanges: Counter<string>;
  readonly ready: Gauge<string>;

  constructor(registry: Registry) {
    const registers = [registry];
    this.commandDuration = new Histogram({
      name: 'ep_redis_command_duration_seconds',
      help: 'Duration of one Redis command at the client (socket queueing + network + server), by client use and command.',
      labelNames: ['client', 'command'],
      buckets: [0.0001, 0.0002, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1],
      registers,
    });
    this.errors = new Counter({
      name: 'ep_redis_errors_total',
      help: 'Failed Redis commands by client use and kind (timeout | conn | readonly | noscript | other).',
      labelNames: ['client', 'kind'],
      registers,
    });
    this.roleChanges = new Counter({
      name: 'ep_redis_role_changes_total',
      help: 'Times the client reconnected to a different node than before (a Sentinel failover it followed).',
      labelNames: ['client'],
      registers,
    });
    this.ready = new Gauge({
      name: 'ep_redis_client_ready',
      help: '1 while the Redis connection is ready, 0 otherwise.',
      labelNames: ['client'],
      registers,
    });
  }
}
