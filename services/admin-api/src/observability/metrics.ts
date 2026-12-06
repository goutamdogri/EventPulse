import { HttpException, Injectable } from '@nestjs/common';
import { Counter, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { classifyError } from '@eventpulse/retry';
import { registerBuildInfo, serviceIdentity } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';
import { newRegistry } from '@eventpulse/metrics';

export const PUT_RESULTS = ['ok', 'invalid', 'not_found', 'precondition_failed', 'unavailable', 'error'] as const;
export type PutResult = (typeof PUT_RESULTS)[number];

/** Stage 5 (S5-F6): every admin write, by what it changes. */
export const WRITE_KINDS = ['tenant_config', 'limits', 'rule', 'endpoint', 'api_key', 'tenant', 'shard', 'override', 'salting'] as const; // S6-F5: tenant, shard, override (directory)
export type WriteKind = (typeof WRITE_KINDS)[number];
export const WRITE_OUTCOMES = ['ok', 'invalid', 'not_found', 'conflict', 'precondition_failed', 'unavailable', 'error'] as const;
export type WriteOutcome = (typeof WRITE_OUTCOMES)[number];

/** The outcome label of a failed write: by HTTP status, or by the error classifier for non-HTTP errors. */
export function outcomeOf(e: unknown): WriteOutcome {
  if (e instanceof HttpException) {
    const s = e.getStatus();
    if (s === 404) return 'not_found';
    if (s === 409) return 'conflict';
    if (s === 412) return 'precondition_failed';
    if (s === 503) return 'unavailable';
    if (s >= 400 && s < 500) return 'invalid';
    return 'error';
  }
  const cls = classifyError(e);
  return cls === 'TRANSIENT_SYSTEMIC' || cls === 'TRANSIENT_RECORD' ? 'unavailable' : 'error';
}

@Injectable()
export class AdminMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  readonly puts: Counter;
  readonly putSeconds: Histogram;
  readonly enqueued: Counter;
  readonly writes: Counter;
  readonly writeSeconds: Histogram;
  /** S5-F9: endpoint URLs refused at registration (stage=register; the notifier counts connect / redirect). */
  readonly ssrfBlocked: Counter;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    // Stage 7 step 2a: ep_build_info, and the standard Kafka metrics of every client this process creates
    const id = serviceIdentity('admin-api');
    registerBuildInfo(this.registry, id);
    instrumentKafkaClients(this.registry, id.service);
    const registers = [this.registry];
    this.puts = new Counter({ name: 'ep_admin_config_puts_total', help: 'PUT /v1/admin/tenants/:id/config by result.', labelNames: ['result'], registers });
    for (const r of PUT_RESULTS) this.puts.labels(r).inc(0);
    this.putSeconds = new Histogram({
      name: 'ep_admin_config_put_seconds',
      help: 'Latency of a config PUT (one transaction: lock, upsert, outbox insert, commit).',
      buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
      registers,
    });
    this.enqueued = new Counter({ name: 'ep_outbox_enqueued_total', help: 'Outbox rows committed by admin-api (one per config.changed event).', labelNames: ['topic'], registers });
    this.writes = new Counter({
      name: 'ep_admin_writes_total',
      help: 'Admin writes (create, update, delete) by entity kind and outcome. ok = committed with its config.changed outbox row(s).',
      labelNames: ['kind', 'outcome'],
      registers,
    });
    for (const k of WRITE_KINDS) this.writes.labels(k, 'ok').inc(0);
    this.writeSeconds = new Histogram({
      name: 'ep_admin_write_duration_seconds',
      help: 'Latency of one admin write (one transaction: tenant lock, entity write, version bump, snapshot, outbox insert, commit).',
      labelNames: ['kind'],
      buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
      registers,
    });
    this.ssrfBlocked = new Counter({ name: 'ep_webhook_ssrf_blocked_total', help: 'Webhook destinations blocked by the SSRF guard, by stage (register | connect | redirect) and reason.', labelNames: ['stage', 'reason'], registers });
  }

  /** Time a write and count its outcome; the error is rethrown unchanged. */
  async track<T>(kind: WriteKind, fn: () => Promise<T>): Promise<T> {
    const end = this.writeSeconds.labels(kind).startTimer();
    try {
      const r = await fn();
      this.writes.labels(kind, 'ok').inc();
      return r;
    } catch (e) {
      this.writes.labels(kind, outcomeOf(e)).inc();
      throw e;
    } finally {
      end();
    }
  }
}
