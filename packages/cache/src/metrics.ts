// Cache metrics (prefix ep_cache_, label `cache` = CacheAside name). One CacheMetrics per registry, shared by
// every cache of the process.
import { Counter, Gauge, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class CacheMetrics {
  readonly requests: Counter<string>;
  readonly originLoads: Counter<string>;
  readonly originLoadSeconds: Histogram<string>;
  readonly coalesced: Counter<string>;
  readonly leaseWaits: Counter<string>;
  readonly invalidations: Counter<string>;
  readonly populateRejectedStale: Counter<string>;
  readonly staleServed: Counter<string>;
  readonly refreshAhead: Counter<string>;
  readonly l2Errors: Counter<string>;
  readonly reshardFallback: Counter<string>;
  readonly originQueueDepth: Gauge<string>;
  readonly originInflight: Gauge<string>;
  readonly l1Entries: Gauge<string>;
  readonly ttlSeconds: Histogram<string>;

  constructor(registry: Registry) {
    const registers = [registry];
    this.requests = new Counter({
      name: 'ep_cache_requests_total',
      help: 'Cache lookups by level (l1 | l2) and result (hit | negative | miss | stale). One get() counts once per level it reached.',
      labelNames: ['cache', 'level', 'result'],
      registers,
    });
    this.originLoads = new Counter({
      name: 'ep_cache_origin_loads_total',
      help: 'Origin loads by outcome (found | not_found | error | timeout | overload).',
      labelNames: ['cache', 'outcome'],
      registers,
    });
    this.originLoadSeconds = new Histogram({
      name: 'ep_cache_origin_load_duration_seconds',
      help: 'Duration of one origin load (after it got a slot).',
      labelNames: ['cache'],
      buckets: [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
      registers,
    });
    this.coalesced = new Counter({ name: 'ep_cache_coalesced_total', help: 'get() calls that joined a load already in flight in this process (single-flight).', labelNames: ['cache'], registers });
    this.leaseWaits = new Counter({
      name: 'ep_cache_lease_waits_total',
      help: 'Cross-node lease: acquired (this node loads), filled (another node filled L2 while we waited), timeout (waited, then loaded ourselves), error (L2 failed: loaded ourselves).',
      labelNames: ['cache', 'outcome'],
      registers,
    });
    this.invalidations = new Counter({ name: 'ep_cache_invalidations_total', help: 'invalidate() calls by source (event | manual | flush).', labelNames: ['cache', 'source'], registers });
    this.populateRejectedStale = new Counter({
      name: 'ep_cache_populate_rejected_stale_total',
      help: 'Loads not cached because an invalidation newer than the loaded version happened meanwhile (version guard), by level.',
      labelNames: ['cache', 'level'],
      registers,
    });
    this.staleServed = new Counter({ name: 'ep_cache_stale_served_total', help: 'Expired entries served because the origin failed or was overloaded (stale-while-error).', labelNames: ['cache'], registers });
    this.refreshAhead = new Counter({ name: 'ep_cache_refresh_ahead_total', help: 'Background refreshes started before expiry (XFetch), by outcome.', labelNames: ['cache', 'outcome'], registers });
    this.l2Errors = new Counter({ name: 'ep_cache_l2_errors_total', help: 'Failed L2 operations by kind (timeout | conn | readonly | noscript | other); each is treated as a miss / skipped write.', labelNames: ['cache', 'op', 'kind'], registers });
    this.reshardFallback = new Counter({
      name: 'ep_cache_l2_reshard_fallback_total',
      help: 'Stage 6: an L2 miss on the new ring owner during a reshard (dual-read / drain), read on the previous owner: hit (adopted), miss (not there), stale (older than the version floor: not served), error (previous owner failed).',
      labelNames: ['result'],
      registers,
    });
    this.originQueueDepth = new Gauge({ name: 'ep_cache_origin_queue_depth', help: 'Loads waiting for an origin slot.', labelNames: ['cache'], registers });
    this.originInflight = new Gauge({ name: 'ep_cache_origin_inflight', help: 'Origin loads running (bounded by originConcurrency).', labelNames: ['cache'], registers });
    this.l1Entries = new Gauge({ name: 'ep_cache_l1_entries', help: 'Entries in L1 (fresh and stale).', labelNames: ['cache'], registers });
    this.ttlSeconds = new Histogram({
      name: 'ep_cache_ttl_seconds',
      help: 'TTL given to new entries (after jitter), by level and kind (positive | negative).',
      labelNames: ['cache', 'level', 'kind'],
      buckets: [1, 5, 15, 30, 60, 120, 240, 300, 360, 480, 600, 900],
      registers,
    });
  }
}
