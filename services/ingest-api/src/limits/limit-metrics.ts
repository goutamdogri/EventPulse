// Metrics of the ingest limit check: S5-F1 (step 4) the check itself and payload rejections; S5-F3 (step 5) the
// per-tenant allowed / denied counters. Tenant labels are bounded: only authenticated tenants get here, and past
// TENANT_LABEL_MAX distinct tenants the rest are folded into "__other__" (the durable per-tenant numbers are the
// usage counters in Redis, which have no such limit).
import { Counter, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';
import { ALL_TENANTS, tenantLabelsEnabled } from '@eventpulse/metrics';

export type LimitOutcome = 'allowed' | 'rate_limited' | 'payload_too_large' | 'inflight' | 'unauthorized' | 'store_error' | 'limiter_error' | 'limiter_unavailable' | 'disabled';
/** inflight: the per-node bulkhead (step 7). */
export type DenyReason = 'rate' | 'payload' | 'inflight';

export const OTHER_TENANT = '__other__';

/** The first `max` tenants seen keep their own label value; later ones share OTHER_TENANT. */
export class TenantLabels {
  private readonly seen = new Set<string>();
  /** enabled: METRICS_TENANT_LABELS (on locally, off in the cloud values: every tenant folds into "__all__"). */
  constructor(
    readonly max: number,
    readonly enabled: boolean = tenantLabelsEnabled(),
  ) {}
  label(tenant: string): string {
    if (!this.enabled) return ALL_TENANTS;
    if (this.seen.has(tenant)) return tenant;
    if (this.seen.size < this.max) {
      this.seen.add(tenant);
      return tenant;
    }
    return OTHER_TENANT;
  }
}

export class LimitMetrics {
  readonly checkSeconds: Histogram<string>;
  readonly payloadRejected: Counter<string>;
  readonly limiterErrors: Counter<string>;
  readonly requests: Counter<string>;
  readonly denied: Counter<string>;
  readonly usageDropped: Counter<string>;
  readonly requestSeconds: Histogram<string>;
  readonly nodeShed: Counter<string>;
  readonly tenants: TenantLabels;

  constructor(registry: Registry, tenantLabelMax = 500) {
    const registers = [registry];
    this.tenants = new TenantLabels(tenantLabelMax);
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
      help: 'Limiter errors outside the failure policy (a bug, not Redis: the policy handles those): the request was let through.',
      registers,
    });
    this.requests = new Counter({
      name: 'ep_ratelimit_requests_total',
      help: 'Authenticated POST /v1/events by tenant and limit decision (denied = 429 rate or 413 payload; allowed = passed the check).',
      labelNames: ['tenant', 'decision'],
      registers,
    });
    this.denied = new Counter({
      name: 'ep_ratelimit_denied_total',
      help: 'Denied requests by tenant and reason (rate = 429, payload = 413, inflight = per-node bulkhead).',
      labelNames: ['tenant', 'reason'],
      registers,
    });
    // S5-F10 (step 7): the number the isolation bound is stated on (server side; the test measures at the client too).
    this.requestSeconds = new Histogram({
      name: 'ep_http_request_duration_seconds',
      help: 'POST /v1/events from the limit check to the end of the response, by tenant (folded past TENANT_LABEL_MAX; unauthenticated = none) and status class.',
      labelNames: ['route', 'tenant', 'status_class'],
      buckets: [0.0005, 0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
      registers,
    });
    this.nodeShed = new Counter({
      name: 'ep_ingest_node_shed_total',
      help: 'POST /v1/events refused with 503 node_overloaded: INGEST_MAX_INFLIGHT requests were already in flight on the node.',
      registers,
    });
    this.usageDropped = new Counter({
      name: 'ep_ingest_usage_dropped_total',
      help: 'Usage counter increments that could not be written to Redis (flush failed or too many pending tenants).',
      registers,
    });
  }

  observeRequest(tenant: string | undefined, status: number, seconds: number): void {
    this.requestSeconds.labels('/v1/events', tenant ? this.tenants.label(tenant) : 'none', `${Math.floor(status / 100)}xx`).observe(seconds);
  }

  allowed(tenant: string): void {
    this.requests.labels(this.tenants.label(tenant), 'allowed').inc();
  }

  deny(tenant: string, reason: DenyReason): void {
    const t = this.tenants.label(tenant);
    this.requests.labels(t, 'denied').inc();
    this.denied.labels(t, reason).inc();
  }

  payload(tenant: string, by: 'header' | 'stream'): void {
    this.payloadRejected.labels(this.tenants.label(tenant), by).inc();
    this.deny(tenant, 'payload');
  }
}
