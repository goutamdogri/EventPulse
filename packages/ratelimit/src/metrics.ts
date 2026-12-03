// Limiter metrics (prefix ep_ratelimit_, label `algorithm`). The per-tenant decision counter is step 5's.
import { Counter, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class LimiterMetrics {
  readonly scriptSeconds: Histogram<string>;
  readonly redisCalls: Counter<string>;
  readonly decisions: Counter<string>;
  readonly leaseRequests: Counter<string>;
  readonly leaseGranted: Counter<string>;
  readonly leaseLocalHits: Counter<string>;
  readonly leaseExpired: Counter<string>;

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
    this.leaseRequests = new Counter({ name: 'ep_ratelimit_lease_requests_total', help: 'Lease calls to Redis (lease.lua), by outcome: full | partial | empty | error.', labelNames: ['outcome'], registers });
    this.leaseGranted = new Counter({ name: 'ep_ratelimit_lease_granted_tokens_total', help: 'Tokens taken from the shared buckets by this node.', registers });
    this.leaseLocalHits = new Counter({ name: 'ep_ratelimit_lease_local_hits_total', help: 'Requests decided from the local balance (no Redis call): allowed, or denied while the bucket is known empty.', labelNames: ['decision'], registers });
    this.leaseExpired = new Counter({ name: 'ep_ratelimit_lease_expired_tokens_total', help: 'Leased tokens dropped unused after LEASE_TTL_MS (never returned to the bucket: this under-admits).', registers });
  }
}

export type DecisionLabel = 'allowed' | 'denied' | 'impossible';
export const decisionLabel = (allowed: boolean, retryAfterMs: number): DecisionLabel => (allowed ? 'allowed' : retryAfterMs < 0 ? 'impossible' : 'denied');
