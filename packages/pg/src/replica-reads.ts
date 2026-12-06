// One way for every service to get tolerant reads (Stage 6, step 2b, S6-F2): the replica pool, its lag probe and the
// ReadRouter, from the environment.
//
//   DATABASE_URL_REPLICA   the replica (default: PgBouncer <db>_ro derived from DATABASE_URL; none for a direct URL)
//   READ_REPLICA           on (default) | off: off = every read on the primary (S3 baseline, or a replica in trouble)
//   REPLICA_MAX_LAG_MS     3000: above this measured staleness tolerant reads go to the primary. Must be above the
//                          heartbeat interval (1 s): the probe's reading is an upper bound that includes it.
//   LAG_PROBE_MS           1000: how often the probe reads the replica's heartbeat
//   (a reading older than 3 x LAG_PROBE_MS counts as no reading: probe_down)

import type { Registry } from '@prometheus-io/client';
import type { Pool } from 'pg';
import { LagMetrics, ReplicaLagProbe } from './lag.js';
import { createPool } from './pool.js';
import { ReadRouter, ReadRouterMetrics } from './router.js';
import type { Queryable } from './router.js';
import { pgUrlsFromEnv } from './urls.js';
import { configError } from '@eventpulse/lifecycle';

export interface ReadRoutingConfig {
  replicaUrl?: string;
  maxLagMs: number;
  probeMs: number;
}

type Env = Record<string, string | undefined>;

function int(env: Env, k: string, def: number, min: number): number {
  const v = env[k];
  if (v === undefined || v === '') return def;
  const n = Number(v);
  if (!Number.isInteger(n) || n < min) configError(`${k} must be an integer >= ${min}`);
  return n;
}

export function readRoutingFromEnv(env: Env = process.env, prefix = 'DATABASE_URL'): ReadRoutingConfig {
  const on = (env.READ_REPLICA ?? 'on').toLowerCase();
  if (on !== 'on' && on !== 'off') configError('READ_REPLICA must be on or off');
  let replicaUrl: string | undefined;
  if (env[prefix] && on === 'on') {
    try {
      replicaUrl = pgUrlsFromEnv(env as NodeJS.ProcessEnv, prefix).replicaUrl;
    } catch {
      replicaUrl = undefined; // not a URL we can derive from: no replica (the primary pool reports the real error)
    }
  }
  return { replicaUrl, maxLagMs: int(env, 'REPLICA_MAX_LAG_MS', 3_000, 0), probeMs: int(env, 'LAG_PROBE_MS', 1_000, 50) };
}

export interface ReplicaReads {
  router: ReadRouter;
  replicaPool?: Pool;
  probe?: ReplicaLagProbe;
  start(): void;
  stop(): Promise<void>;
}

export function createReplicaReads(o: {
  service: string;
  primary: Queryable;
  config: ReadRoutingConfig;
  registry?: Registry;
  /** Shared metric objects when several routers live in one process (one registry, one family). */
  metrics?: { router?: ReadRouterMetrics; lag?: LagMetrics };
  poolMax?: number;
  queryTimeoutMs?: number;
}): ReplicaReads {
  // one family per registry (S6-F5: a process may hold several routers: the core one and one per shard)
  const routerMetrics = o.metrics?.router ?? (o.registry ? readRouterMetricsFor(o.registry) : undefined);
  const lagMetrics = o.metrics?.lag ?? (o.registry ? lagMetricsFor(o.registry) : undefined);
  let replicaPool: Pool | undefined;
  let probe: ReplicaLagProbe | undefined;
  if (o.config.replicaUrl) {
    replicaPool = createPool({ url: o.config.replicaUrl, name: `${o.service}:replica`, max: o.poolMax ?? 4, queryTimeoutMs: o.queryTimeoutMs, onIdleError: () => undefined });
    probe = new ReplicaLagProbe(replicaPool, o.service, o.config.probeMs, lagMetrics);
  }
  const router = new ReadRouter({
    service: o.service,
    primary: o.primary,
    replica: replicaPool,
    probe,
    maxLagMs: o.config.maxLagMs,
    probeMaxAgeMs: 3 * o.config.probeMs,
    metrics: routerMetrics,
  });
  return {
    router,
    replicaPool,
    probe,
    start: () => probe?.start(),
    stop: async () => {
      probe?.stop();
      await replicaPool?.end().catch(() => undefined);
    },
  };
}

const routerByRegistry = new WeakMap<Registry, ReadRouterMetrics>();
const lagByRegistry = new WeakMap<Registry, LagMetrics>();
/** The ReadRouterMetrics of a registry (created once: several routers of one process share the family). */
export function readRouterMetricsFor(registry: Registry): ReadRouterMetrics {
  let m = routerByRegistry.get(registry);
  if (!m) routerByRegistry.set(registry, (m = new ReadRouterMetrics(registry)));
  return m;
}
/** The LagMetrics of a registry (created once). */
export function lagMetricsFor(registry: Registry): LagMetrics {
  let m = lagByRegistry.get(registry);
  if (!m) lagByRegistry.set(registry, (m = new LagMetrics(registry)));
  return m;
}
