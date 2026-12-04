// ep_notifier_* (S5-F8, step 9b). Endpoint labels bounded: the first ENDPOINT_LABEL_MAX endpoints keep theirs.
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';

export class NotifierMetrics {
  readonly registry = new Registry();
  readonly attempts: Counter<string>;
  readonly duration: Histogram<string>;
  readonly latency: Histogram<string>;
  readonly duplicates: Counter<string>;
  readonly inflight: Gauge<string>;
  readonly results: Counter<string>;
  readonly disabled: Counter<string>;
  readonly undecodable: Counter<string>;
  private readonly seen = new Set<string>();

  constructor(readonly endpointLabelMax = 100) {
    const registers = [this.registry];
    collectDefaultMetrics({ register: this.registry });
    this.attempts = new Counter({ name: 'ep_notifier_attempts_total', help: 'Webhook delivery attempts by endpoint and outcome: success | transient | permanent.', labelNames: ['endpoint', 'outcome'], registers });
    this.duration = new Histogram({ name: 'ep_notifier_delivery_duration_seconds', help: 'One HTTP attempt, request to response (or error).', labelNames: ['endpoint'], buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15], registers });
    this.latency = new Histogram({ name: 'ep_notifier_delivery_latency_seconds', help: 'From the created_at of the action (the transition) to the 2xx: "condition met to webhook received".', buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300], registers });
    this.duplicates = new Counter({ name: 'ep_notifier_duplicates_suppressed_total', help: 'actions.pending messages whose action was delivered already (action_log): skipped.', registers });
    this.inflight = new Gauge({ name: 'ep_notifier_inflight', help: 'HTTP attempts in flight, by endpoint.', labelNames: ['endpoint'], registers });
    this.results = new Counter({ name: 'ep_notifier_actions_total', help: 'Actions finished by this process, by result: delivered | failed | dlq | duplicate | undecodable.', labelNames: ['result'], registers });
    this.disabled = new Counter({ name: 'ep_notifier_endpoints_disabled_total', help: 'Endpoints disabled after ENDPOINT_GONE_DISABLE consecutive 410s (config.changed emitted).', registers });
    this.undecodable = new Counter({ name: 'ep_notifier_undecodable_total', help: 'actions.pending messages that do not decode (skipped, offset committed).', registers });
  }

  endpoint(id: string): string {
    if (this.seen.has(id)) return id;
    if (this.seen.size < this.endpointLabelMax) {
      this.seen.add(id);
      return id;
    }
    return '__other__';
  }
}
