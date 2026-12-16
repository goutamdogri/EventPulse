// Limiter metrics (prefix ep_ratelimit_, label `algorithm`). The per-tenant decision counter is step 5's.
import { Counter, Gauge, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class LimiterMetrics {
  readonly scriptSeconds: Histogram<string>;
  readonly redisCalls: Counter<string>;
  readonly decisions: Counter<string>;
  readonly leaseRequests: Counter<string>;
  readonly leaseGranted: Counter<string>;
  readonly leaseLocalHits: Counter<string>;
  readonly leaseExpired: Counter<string>;
  readonly fallbacks: Counter<string>;
  readonly breakerState: Gauge<string>;
  readonly redisRtt: Histogram<string>;
  readonly failovers: Counter<string>;
  readonly clockSkew: Gauge<string>;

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
      help: 'Limiter decisions: allowed | denied | impossible (cost above burst / limit), by source: redis | lease | local | failopen.',
      labelNames: ['algorithm', 'decision', 'source'],
      registers,
    });
    this.leaseRequests = new Counter({ name: 'ep_ratelimit_lease_requests_total', help: 'Lease calls to Redis (lease.lua), by outcome: full | partial | empty | error.', labelNames: ['outcome'], registers });
    this.leaseGranted = new Counter({ name: 'ep_ratelimit_lease_granted_tokens_total', help: 'Tokens taken from the shared buckets by this node.', registers });
    this.leaseLocalHits = new Counter({ name: 'ep_ratelimit_lease_local_hits_total', help: 'Requests decided from the local balance (no Redis call): allowed, or denied while the bucket is known empty.', labelNames: ['decision'], registers });
    this.leaseExpired = new Counter({ name: 'ep_ratelimit_lease_expired_tokens_total', help: 'Leased tokens dropped unused after LEASE_TTL_MS (never returned to the bucket: this under-admits).', registers });
    // S5-F4 (step 6): the failure policy in front of Redis.
    this.fallbacks = new Counter({
      name: 'ep_ratelimit_fallback_total',
      help: 'Decisions made without Redis, by failure policy (open | closed | local) and why: timeout | conn | breaker_open.',
      labelNames: ['policy', 'reason'],
      registers,
    });
    this.breakerState = new Gauge({ name: 'ep_ratelimit_breaker_state', help: 'Breaker in front of the limiter Redis: 0 closed, 1 half-open, 2 open.', labelNames: ['limiter'], registers });
    this.redisRtt = new Histogram({
      name: 'ep_ratelimit_redis_rtt_seconds',
      help: 'Successful limiter calls to Redis as seen by the failure policy (the timeout budget is LIMITER_TIMEOUT_MS).',
      labelNames: ['limiter'],
      buckets: [0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.003, 0.005, 0.01, 0.025, 0.05],
      registers,
    });
    // R12: which clock the scripts use; the value is the skew added to the node's clock (0 with redis: not used).
    this.clockSkew = new Gauge({ name: 'ep_ratelimit_clock_skew_ms', help: 'Limiter time source (clock = redis: Redis TIME in the script, production; app: this node\'s clock, LIMITER_CLOCK=app, experiments only) and the LIMITER_CLOCK_SKEW_MS added to it.', labelNames: ['clock'], registers });
    this.failovers = new Counter({ name: 'ep_ratelimit_failovers_total', help: 'Sentinel failovers followed by the limiter Redis client (buckets may come back fuller: at most one burst).', labelNames: ['limiter'], registers });
  }
}

export type DecisionLabel = 'allowed' | 'denied' | 'impossible';
export const decisionLabel = (allowed: boolean, retryAfterMs: number): DecisionLabel => (allowed ? 'allowed' : retryAfterMs < 0 ? 'impossible' : 'denied');
