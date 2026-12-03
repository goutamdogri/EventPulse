// S5-F1 (step 4) metrics of the ingest limit check. Per-tenant allowed / denied counters are step 5's.
import { Counter, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export type LimitOutcome = 'allowed' | 'rate_limited' | 'payload_too_large' | 'unauthorized' | 'store_error' | 'limiter_error' | 'disabled';

export class LimitMetrics {
  readonly checkSeconds: Histogram<string>;
  readonly payloadRejected: Counter<string>;
  readonly limiterErrors: Counter<string>;

  constructor(registry: Registry) {
    const registers = [registry];
    this.checkSeconds = new Histogram({
      name: 'ep_ingest_limit_check_duration_seconds',
      help: 'The whole pre-body limit check of POST /v1/events (auth, tenant limits, payload cap, limiter), by outcome.',
      labelNames: ['outcome'],
      buckets: [0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25],
      registers,
    });
    this.payloadRejected = new Counter({
      name: 'ep_ingest_payload_rejected_total',
      help: "Requests refused with 413 because the body exceeds the tenant's max_payload_bytes (by Content-Length or while streaming).",
      labelNames: ['tenant', 'by'],
      registers,
    });
    this.limiterErrors = new Counter({
      name: 'ep_ingest_limiter_errors_total',
      help: 'Limiter calls that failed (Redis down / slow): the request was let through (fail open until the step-6 policy).',
      registers,
    });
  }
}
