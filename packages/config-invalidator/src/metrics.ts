import { Counter, Gauge, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class InvalidationMetrics {
  readonly lag: Histogram<string>;
  readonly events: Counter<string>;
  readonly flushes: Counter<string>;
  readonly caughtUp: Gauge<string>;
  readonly lastCaughtUpAge: Gauge<string>;

  constructor(registry: Registry) {
    const registers = [registry];
    this.lag = new Histogram({
      name: 'ep_cache_invalidation_lag_seconds',
      help: 'config.changed changed_at (admin commit) -> invalidation applied on this node: outbox relay + Kafka + consumer.',
      labelNames: ['kind'],
      buckets: [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60],
      registers,
    });
    this.events = new Counter({
      name: 'ep_cache_invalidation_events_total',
      help: 'config.changed messages by kind and outcome: applied, ignored (kind rule), fallback (undecodable: invalidated from key + headers, or L1 flushed).',
      labelNames: ['kind', 'outcome'],
      registers,
    });
    this.flushes = new Counter({
      name: 'ep_cache_invalidation_flushes_total',
      help: 'Whole-L1 flushes: ready (consumer assigned and caught up after start), gap (not caught up for longer than CFG_INVAL_MAX_GAP_MS).',
      labelNames: ['reason'],
      registers,
    });
    this.caughtUp = new Gauge({ name: 'ep_cache_invalidation_caught_up', help: '1 while the invalidation consumer is assigned and at the end of config.changed.', registers });
    this.lastCaughtUpAge = new Gauge({ name: 'ep_cache_invalidation_last_caught_up_age_seconds', help: 'Seconds since the invalidation consumer was last seen caught up.', registers });
  }
}
