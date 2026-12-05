// Shard router metrics (Stage 6, step 5b). One set per registry (several routers in a process share it).
//
//   ep_shard_map_epoch{service}                         the map epoch this process routes with (instance: the scrape)
//   ep_shard_map_age_seconds{service}                   since the directory last confirmed the map (load or poll):
//                                                       grows while the directory is down (the router serves from cache)
//   ep_shard_map_refresh_total{service,trigger,result}  trigger start | event | poll | miss; result ok | error | stale
//   ep_shard_route_total{shard,kind}                    tenant routings by shard and pool kind (txn | session | read)
//   ep_shard_route_errors_total{reason}                 not_placed | unknown_shard | directory_unavailable
import { Counter, Gauge } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class ShardRouterMetrics {
  readonly epoch: Gauge<string>;
  readonly age: Gauge<string>;
  readonly refresh: Counter<string>;
  readonly routes: Counter<string>;
  readonly errors: Counter<string>;
  /** service -> seconds since confirmation, read at scrape time */
  readonly ages = new Map<string, () => number>();

  constructor(registry: Registry) {
    const registers = [registry];
    const ages = this.ages;
    this.epoch = new Gauge({ name: 'ep_shard_map_epoch', help: 'Shard map epoch this process routes with.', labelNames: ['service'], registers });
    this.age = new Gauge({
      name: 'ep_shard_map_age_seconds',
      help: 'Seconds since the directory last confirmed this process\'s shard map (load or poll). Grows while the directory is down: routing continues from the cached map.',
      labelNames: ['service'],
      registers,
      collect() {
        for (const [service, f] of ages) this.labels(service).set(f());
      },
    });
    this.refresh = new Counter({ name: 'ep_shard_map_refresh_total', help: 'Shard map refreshes by trigger (start | event | poll | miss) and result (ok | error | stale).', labelNames: ['service', 'trigger', 'result'], registers });
    this.routes = new Counter({ name: 'ep_shard_route_total', help: 'Tenant routings by shard and pool kind.', labelNames: ['shard', 'kind'], registers });
    this.errors = new Counter({ name: 'ep_shard_route_errors_total', help: 'Routings that failed: not_placed | unknown_shard | directory_unavailable.', labelNames: ['reason'], registers });
  }
}

const byRegistry = new WeakMap<Registry, ShardRouterMetrics>();
export function shardRouterMetricsFor(registry: Registry): ShardRouterMetrics {
  let m = byRegistry.get(registry);
  if (!m) byRegistry.set(registry, (m = new ShardRouterMetrics(registry)));
  return m;
}
