// ep_notifier_* (S5-F8, step 9b). Endpoint labels bounded: the first ENDPOINT_LABEL_MAX endpoints keep theirs.
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { ALL_TENANTS, tenantLabelsEnabled } from '@eventpulse/metrics';
import { newRegistry } from '@eventpulse/metrics';

export class NotifierMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  readonly attempts: Counter<string>;
  readonly duration: Histogram<string>;
  readonly latency: Histogram<string>;
  readonly firstAttemptDelay: Histogram<string>;
  readonly duplicates: Counter<string>;
  readonly inflight: Gauge<string>;
  readonly results: Counter<string>;
  readonly disabled: Counter<string>;
  readonly undecodable: Counter<string>;
  readonly retries: Counter<string>;
  readonly dlq: Counter<string>;
  readonly dlqSize: Gauge<string>;
  readonly dlqOldest: Gauge<string>;
  readonly breakerState: Gauge<string>;
  readonly breakerTransitions: Counter<string>;
  readonly deferred: Counter<string>;
  readonly workersBusy: Gauge<string>;
  readonly held: Gauge<string>;
  /** S5-F9 */
  readonly ssrfBlocked: Counter<string>;
  private readonly seen = new Set<string>();

  private readonly endpointLabels = tenantLabelsEnabled();

  constructor(readonly endpointLabelMax = 100) {
    const registers = [this.registry];
    collectDefaultMetrics({ register: this.registry });
    this.attempts = new Counter({ name: 'ep_notifier_attempts_total', help: 'Webhook delivery attempts by endpoint and outcome: success | transient | permanent.', labelNames: ['endpoint', 'outcome'], registers });
    this.duration = new Histogram({ name: 'ep_notifier_delivery_duration_seconds', help: 'One HTTP attempt, request to response (or error).', labelNames: ['endpoint'], buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15], registers });
    // S7-F9 (step 4a): the notification-delivery SLI. Per action, once: its first attempt (attempt 1) started this long
    // after the transition (the action's created_at). No endpoint label: the SLO is about the platform, not a receiver.
    this.firstAttemptDelay = new Histogram({ name: 'ep_notifier_first_attempt_delay_seconds', help: 'From the transition (action created_at) to the start of its first webhook attempt; the notification-delivery SLI (good = within 60 s).', buckets: [0.5, 1, 2, 5, 10, 20, 30, 45, 60, 90, 120, 300, 600], registers });
    this.latency = new Histogram({ name: 'ep_notifier_delivery_latency_seconds', help: 'From the created_at of the action (the transition) to the 2xx: "condition met to webhook received".', buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300], registers });
    this.duplicates = new Counter({ name: 'ep_notifier_duplicates_suppressed_total', help: 'actions.pending messages whose action was delivered already (action_log): skipped.', registers });
    this.inflight = new Gauge({ name: 'ep_notifier_inflight', help: 'HTTP attempts in flight, by endpoint.', labelNames: ['endpoint'], registers });
    this.results = new Counter({ name: 'ep_notifier_actions_total', help: 'Actions handled by this process, by result: delivered | retry | dlq | deferred | duplicate | undecodable.', labelNames: ['result'], registers });
    this.disabled = new Counter({ name: 'ep_notifier_endpoints_disabled_total', help: 'Endpoints disabled after ENDPOINT_GONE_DISABLE consecutive 410s (config.changed emitted).', registers });
    this.retries = new Counter({ name: 'ep_notifier_retry_total', help: 'Actions sent to a retry tier after a transient failure (not deferrals), by tier.', labelNames: ['tier'], registers });
    this.dlq = new Counter({ name: 'ep_notifier_dlq_total', help: 'Actions dead-lettered to actions.dlq, by reason (http_4xx, timeout_exhausted, expired, endpoint_disabled, ...).', labelNames: ['reason'], registers });
    this.dlqSize = new Gauge({ name: 'ep_notifier_dlq_size', help: 'Dead letters in actions.dlq not replayed yet (dlq_meta).', registers });
    this.dlqOldest = new Gauge({ name: 'ep_notifier_dlq_oldest_age_seconds', help: 'Age of the oldest unreplayed actions.dlq dead letter (first failure).', registers });
    this.breakerState = new Gauge({ name: 'ep_notifier_breaker_state', help: 'Breaker of an endpoint in this process: 0 closed, 1 half-open, 2 open.', labelNames: ['endpoint'], registers });
    this.breakerTransitions = new Counter({ name: 'ep_notifier_breaker_transitions_total', help: 'Endpoint breaker transitions, by the state entered.', labelNames: ['to'], registers });
    this.deferred = new Counter({ name: 'ep_notifier_deferred_total', help: 'Actions put back on tier 1 WITHOUT an attempt: breaker open, endpoint cap or tenant cap full, or another copy of the same key in flight here.', labelNames: ['reason'], registers });
    this.held = new Gauge({ name: 'ep_notifier_held_records', help: 'Retry-tier records held in memory until their not_before (NOTIFIER_MAX_DELAYED bounds it).', registers });
    this.workersBusy = new Gauge({ name: 'ep_notifier_workers_busy', help: 'NOTIFIER_WORKERS in use.', registers });
    this.ssrfBlocked = new Counter({ name: 'ep_webhook_ssrf_blocked_total', help: 'Webhook destinations blocked by the SSRF guard, by stage (connect | redirect; admin-api counts register) and reason.', labelNames: ['stage', 'reason'], registers });
    this.undecodable = new Counter({ name: 'ep_notifier_undecodable_total', help: 'actions.pending messages that do not decode (skipped, offset committed).', registers });
  }

  endpoint(id: string): string {
    if (!this.endpointLabels) return ALL_TENANTS; // METRICS_TENANT_LABELS=off: one series for every endpoint
    if (this.seen.has(id)) return id;
    if (this.seen.size < this.endpointLabelMax) {
      this.seen.add(id);
      return id;
    }
    return '__other__';
  }
}
