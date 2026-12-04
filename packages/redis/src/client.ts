// The one way services create an ioredis client (Stage 5, step 0).
//
// Profiles:
//   hot          a request waits on it (idempotency, rate limiter). A dead or slow Redis must cost a request at
//                most commandTimeoutMs, and nothing is queued or retried behind the caller's back:
//                commandTimeout, maxRetriesPerRequest 0, enableOfflineQueue false, autoResendUnfulfilledCommands
//                false. The caller's failure policy decides what a failure means (IDEM_FAILURE_POLICY, S5-F4).
//   background   nobody is waiting synchronously (rule state, usage counters, invalidation): ioredis defaults
//                (offline queue, retries) with a longer timeout so it rides through a failover.
//
// Sentinel mode: the client asks the sentinels for the primary, follows +switch-master (failoverDetector), and maps
// the announced container addresses through natMap. updateSentinels is OFF: the sentinels announce each other by
// container name, which the host cannot reach; the configured list is the list.
//
// Lua scripts are defined with defineCommand (scripts.ts): EVALSHA, and EVAL on NOSCRIPT, which is what happens on
// a freshly promoted primary that never saw SCRIPT LOAD.

import { Redis } from 'ioredis';
import type { RedisOptions } from 'ioredis';
import type { RedisConfig } from './config.js';
import { describeRedis } from './config.js';
import { classifyRedisError } from './metrics.js';
import type { RedisMetrics } from './metrics.js';

export type RedisProfile = 'hot' | 'background';

export interface CreateRedisOptions {
  profile: RedisProfile;
  /** Label of this client in metrics and logs: idempotency, limiter, cache, rule-state, ... */
  name: string;
  metrics?: RedisMetrics;
  log?: { log(msg: string): void; warn(msg: string): void };
  /** Do not connect until the first command (or connect()). */
  lazyConnect?: boolean;
  /** Called when the client is ready on a different node than before (failover followed). */
  onNodeChange?: (from: string, to: string) => void;
}

/** Reconnect backoff: 100 ms doubling to 2 s, forever (the profile decides whether callers wait for it). */
export const reconnectDelay = (attempt: number) => Math.min(100 * 2 ** Math.min(attempt, 5), 2_000);

/** The ioredis options for a config and profile (pure, unit tested). */
export function buildRedisOptions(cfg: RedisConfig, profile: RedisProfile, extra: Pick<CreateRedisOptions, 'name' | 'lazyConnect'>): RedisOptions {
  const common: RedisOptions = {
    connectionName: `ep-${extra.name}`,
    connectTimeout: cfg.connectTimeoutMs,
    retryStrategy: reconnectDelay,
    lazyConnect: extra.lazyConnect ?? false,
  };
  const byProfile: RedisOptions =
    profile === 'hot'
      ? { commandTimeout: cfg.commandTimeoutMs, maxRetriesPerRequest: 0, enableOfflineQueue: false, autoResendUnfulfilledCommands: false }
      : { commandTimeout: cfg.backgroundCommandTimeoutMs };
  if (cfg.mode === 'standalone') return { ...common, ...byProfile };
  return {
    ...common,
    ...byProfile,
    sentinels: cfg.sentinels.map((s) => ({ host: s.host, port: s.port })),
    name: cfg.sentinelName,
    db: cfg.db,
    role: 'master',
    natMap: cfg.natMap,
    failoverDetector: true,
    updateSentinels: false,
    sentinelCommandTimeout: 500,
    sentinelRetryStrategy: (attempt: number) => Math.min(100 * 2 ** Math.min(attempt, 4), 1_000),
  };
}

interface CommandLike {
  name: string;
  promise: Promise<unknown>;
}

/** Time every command and count its failures. Patches this client's sendCommand (one wrapper per client). */
export function instrument(client: Redis, metrics: RedisMetrics, name: string): void {
  const original = client.sendCommand.bind(client) as (command: CommandLike, stream?: unknown) => unknown;
  (client as unknown as { sendCommand: typeof original }).sendCommand = (command: CommandLike, stream?: unknown) => {
    const start = process.hrtime.bigint();
    const done = (ok: boolean, e?: unknown) => {
      metrics.commandDuration.labels(name, command.name).observe(Number(process.hrtime.bigint() - start) / 1e9);
      if (!ok) metrics.errors.labels(name, classifyRedisError(e)).inc();
    };
    command.promise.then(
      () => done(true),
      (e) => done(false, e),
    );
    return original(command, stream);
  };
}

/** The node the client is connected to right now ("host:port" as seen from this process), or null. */
export function connectedNode(client: Redis): string | null {
  const s = (client as unknown as { stream?: { remoteAddress?: string; remotePort?: number } }).stream;
  return s?.remoteAddress && s.remotePort ? `${s.remoteAddress}:${s.remotePort}` : null;
}

export function createRedis(cfg: RedisConfig, o: CreateRedisOptions): Redis {
  const opts = buildRedisOptions(cfg, o.profile, o);
  const client = cfg.mode === 'standalone' ? new Redis(cfg.url, opts) : new Redis(opts);
  if (o.metrics) instrument(client, o.metrics, o.name);
  const where = describeRedis(cfg);
  let up = false;
  let lastNode: string | null = null;
  client.on('ready', () => {
    up = true;
    o.metrics?.ready.labels(o.name).set(1);
    const node = connectedNode(client);
    if (lastNode && node && node !== lastNode) {
      o.metrics?.roleChanges.labels(o.name).inc();
      o.log?.warn(`redis[${o.name}] now on ${node} (was ${lastNode}): failover followed`);
      o.onNodeChange?.(lastNode, node);
    } else {
      o.log?.log(`redis[${o.name}] connected (${where}${node ? `, node ${node}` : ''})`);
    }
    if (node) lastNode = node;
  });
  // Without a listener ioredis prints every reconnect error. Log the transition once.
  client.on('error', (e: Error) => {
    if (up) o.log?.warn(`redis[${o.name}] error (${where}): ${e.message}`);
    up = false;
    o.metrics?.ready.labels(o.name).set(0);
  });
  client.on('end', () => o.metrics?.ready.labels(o.name).set(0));
  return client;
}

/** quit, or disconnect if quit cannot complete (Redis down). */
export async function closeRedis(client: Redis): Promise<void> {
  await client.quit().catch(() => client.disconnect());
}
