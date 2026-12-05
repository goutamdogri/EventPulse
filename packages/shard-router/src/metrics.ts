// Shard router metrics (Stage 6, step 5b). One set per registry (several routers in a process share it).
//
//   ep_shard_map_epoch{service}                         the map epoch this process routes with (instance: the scrape)
//   ep_shard_map_age_seconds{service}                   since the directory last confirmed the map (load or poll):
//                                                       grows while the directory is down (the router serves from cache)
//   ep_shard_map_refresh_total{service,trigger,result}  trigger start | event | poll | miss; result ok | error | stale
//   ep_shard_route_total{shard,kind}                    tenant routings by shard and pool kind (txn | session | read)
//   ep_shard_route_errors_total{reason}                 not_placed | unknown_shard | directory_unavailable
//   ep_scatter_shard_duration_seconds{shard,result}     one shard's part of a scatter (ok | error | timeout)
//   ep_scatter_gather_duration_seconds{mode}            a whole scatter-gather (~ the slowest shard, capped by the timeout)
//   ep_fenced_writes_total{shard,reason}               step 6b: moved (EP001, map refreshed, retried once) | frozen
//                                                       (EP002, retried) | moved_read (a stale read redirected)
//   ep_scatter_partial_total{mode}                      gathers that missed at least one shard (partial / 503)
//   ep_shard_tx_duration_seconds{shard}                 step 8: one withTenantTx attempt (connect .. COMMIT)
//   ep_shard_tenants{service,shard,state}               step 8: tenants placed on each non-retired shard in the map
//                                                       this process routes with (every router reports the same:
//                                                       aggregate with max by (shard))
import { Counter, Gauge, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class ShardRouterMetrics {
  readonly epoch: Gauge<string>;
  readonly age: Gauge<string>;
  readonly refresh: Counter<string>;
  readonly routes: Counter<string>;
  readonly errors: Counter<string>;
  readonly scatterShard: Histogram<string>;
  readonly scatterGather: Histogram<string>;
  readonly scatterPartial: Counter<string>;
  readonly fenced: Counter<string>;
  readonly txDuration: Histogram<string>;
  readonly tenants: Gauge<string>;
  /** service -> seconds since confirmation, read at scrape time */
  readonly ages = new Map<string, () => number>();
  /** service -> tenants per shard of its map ({shard, state, tenants}), read at scrape time */
  readonly placements = new Map<string, () => { shard: string; state: string; tenants: number }[]>();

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
    const buckets = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5];
    this.scatterShard = new Histogram({ name: 'ep_scatter_shard_duration_seconds', help: 'One shard\'s part of a scatter-gather, by result (ok | error | timeout).', labelNames: ['shard', 'result'], buckets, registers });
    this.scatterGather = new Histogram({ name: 'ep_scatter_gather_duration_seconds', help: 'A whole scatter-gather (the slowest shard, capped by the per-shard timeout).', labelNames: ['mode'], buckets, registers });
    this.scatterPartial = new Counter({ name: 'ep_scatter_partial_total', help: 'Scatter-gathers that missed at least one shard: partial answers (mode partial) or 503 (all-or-error).', labelNames: ['mode'], registers });
    this.fenced = new Counter({ name: 'ep_fenced_writes_total', help: 'Writes (and reads) a shard fenced for a tenant: moved (EP001: map refreshed, retried once on the new shard), frozen (EP002: retried), moved_read (a stale read redirected).', labelNames: ['shard', 'reason'], registers });
    this.txDuration = new Histogram({ name: 'ep_shard_tx_duration_seconds', help: 'One tenant transaction on a shard (withTenantTx attempt: connect .. COMMIT / ROLLBACK).', labelNames: ['shard'], buckets, registers });
    const placements = this.placements;
    this.tenants = new Gauge({
      name: 'ep_shard_tenants',
      help: 'Tenants placed on each shard (not retired) in the map this process routes with. Every router reports the same map: aggregate with max by (shard).',
      labelNames: ['service', 'shard', 'state'],
      registers,
      collect() {
        this.reset();
        for (const [service, f] of placements) for (const p of f()) this.labels(service, p.shard, p.state).set(p.tenants);
      },
    });
    this.errors = new Counter({ name: 'ep_shard_route_errors_total', help: 'Routings that failed: not_placed | unknown_shard | directory_unavailable.', labelNames: ['reason'], registers });
  }
}

const byRegistry = new WeakMap<Registry, ShardRouterMetrics>();
export function shardRouterMetricsFor(registry: Registry): ShardRouterMetrics {
  let m = byRegistry.get(registry);
  if (!m) byRegistry.set(registry, (m = new ShardRouterMetrics(registry)));
  return m;
}
