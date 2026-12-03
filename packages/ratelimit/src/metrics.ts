// Limiter metrics (prefix ep_ratelimit_, label `algorithm`). The per-tenant decision counter is step 5's.
import { Counter, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class LimiterMetrics {
  readonly scriptSeconds: Histogram<string>;
  readonly redisCalls: Counter<string>;
  readonly decisions: Counter<string>;

  constructor(registry: Registry) {
    const registers = [registry];
    this.scriptSeconds = new Histogram({
      name: 'ep_ratelimit_script_duration_seconds',
      help: 'Round trip of one limiter script call (EVALSHA, NOSCRIPT retry included), as seen by the node.',
      labelNames: ['algorithm'],
      buckets: [0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1],
      registers,
    });
    this.redisCalls = new Counter({
      name: 'ep_ratelimit_redis_calls_total',
      help: 'Limiter script calls sent to Redis (the lease limiter of step 3b sends far fewer than requests).',
      labelNames: ['algorithm', 'outcome'],
      registers,
    });
    this.decisions = new Counter({
      name: 'ep_ratelimit_decisions_total',
      help: 'Limiter decisions: allowed | denied | impossible (cost above burst / limit).',
      labelNames: ['algorithm', 'decision'],
      registers,
    });
  }
}

export type DecisionLabel = 'allowed' | 'denied' | 'impossible';
export const decisionLabel = (allowed: boolean, retryAfterMs: number): DecisionLabel => (allowed ? 'allowed' : retryAfterMs < 0 ? 'impossible' : 'denied');
