import { Inject, Injectable, Optional } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { encodeEvent } from '@eventpulse/kafka-config';
import { FaultInjector } from '@eventpulse/fault-injector';
import { Idempotency, eventContentHash, validateIdempotencyKey } from '@eventpulse/idempotency';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { BatcherService } from '../kafka/batcher.service.js';
import { FAULT_INJECTOR, IDEMPOTENCY } from '../idempotency/idempotency.module.js';
import { IdempotencyInProgressError, IdempotencyKeyReusedError } from '../idempotency/errors.js';
import { CreateEventDto } from './create-event.dto.js';
import { SchemaService } from '../schema/schema.service.js';
import { EventTimeMetrics } from './event-time-metrics.js';
import { QUEUE_SHARE } from '../limits/limits.module.js';
import type { TenantQueueShare } from '../limits/queue-share.js';
import { SaltingService } from '../salting/salting.module.js';
import { OccurredAtOutOfRangeError, checkSkew, normalizeOccurredAt } from './event-time.js';
import { trace } from '@opentelemetry/api';
import { injectTraceHeaders } from '@eventpulse/kafka-config';
import { logger } from '../log.js';

const REQUEST_ID_RE = /^[A-Za-z0-9._:-]{1,128}$/;

export interface IngestResult {
  event_id: string;
  /** true = an earlier request with the same key already produced it; nothing new was produced. */
  replayed: boolean;
}

@Injectable()
export class EventsService {
  constructor(
    private readonly batcher: BatcherService,
    @Inject(CONFIG) private readonly cfg: AppConfig,
    @Inject(IDEMPOTENCY) private readonly idem: Idempotency,
    @Inject(FAULT_INJECTOR) private readonly faults: FaultInjector,
    private readonly schema: SchemaService,
    @Optional() private readonly time?: EventTimeMetrics,
    @Optional() @Inject(QUEUE_SHARE) private readonly queueShare?: TenantQueueShare,
    @Optional() private readonly salting?: SaltingService,
  ) {}

  /**
   * S3-F1: idempotent ingest. Key = the Idempotency-Key header, or the body's event_id when there is none, scoped
   * by tenant. Resolves after Kafka acknowledged the event (or with the original result for a completed key);
   * rejects with IdempotencyInProgressError (409), IdempotencyKeyReusedError (422), InvalidIdempotencyKeyError
   * (400), IdempotencyUnavailableError (503, policy closed) or the produce error (503 etc.).
   *
   * Gaps, by design (documented in docs/api-contract.md):
   *  - dies after produce, before complete: the key stays inflight for IDEM_INFLIGHT_TTL_S (retries get 409),
   *    then a retry produces a second copy, which the sink's key absorbs (counted there).
   *  - produce fails ambiguously (send timeout: Kafka may have it): the key is released, the retry may produce a
   *    second copy, absorbed by the sink.
   */
  async ingest(tenantId: string, input: CreateEventDto, receivedAt: Date, opts: { idempotencyKey?: string; requestId?: string } = {}): Promise<IngestResult> {
    // S3-F8: occurred_at normalized (UTC, milliseconds) and bounded against received_at BEFORE anything else, so a
    // rejected event consumes no idempotency key and produces nothing. The normalized value is hashed and stored.
    const e: CreateEventDto = { ...input, occurred_at: normalizeOccurredAt(input.occurred_at) };
    let latenessS: number;
    try {
      latenessS = checkSkew(e.occurred_at, receivedAt, this.cfg.eventTime);
    } catch (err) {
      if (err instanceof OccurredAtOutOfRangeError) this.time?.reject(err.reason);
      throw err;
    }
    const key = opts.idempotencyKey !== undefined ? validateIdempotencyKey(opts.idempotencyKey) : e.event_id.toLowerCase();
    const hash = eventContentHash({
      tenant_id: tenantId,
      event_id: e.event_id,
      type: e.type,
      occurred_at: e.occurred_at,
      schema_version: e.schema_version,
      payload: e.payload,
    });

    const begin = await this.idem.begin(tenantId, key, hash);
    if (begin.kind === 'replay') return { event_id: begin.eventId, replayed: true };
    if (begin.kind === 'in_progress') throw new IdempotencyInProgressError();
    if (begin.kind === 'mismatch') throw new IdempotencyKeyReusedError();

    const ticket = begin.kind === 'new' ? begin.ticket : undefined; // bypass: fail_open / disabled
    this.faults.hit('api:before-produce');
    try {
      // S7-F9 (step 4a): an injected error here is a 500 (a bad event for the availability SLO): the live alert check
      // arms it (DEBUG_FAULTS=true, FAULT_ERRORS=api:before-produce=EINJECTEDx*). A no-op when nothing is armed.
      this.faults.maybeFail('api:before-produce');
      await this.publish(tenantId, e, receivedAt, opts.requestId);
    } catch (err) {
      if (ticket) await this.idem.release(ticket); // the client's retry is then a first attempt
      throw err;
    }
    this.faults.hit('api:after-produce-before-complete');
    this.time?.observe(latenessS);
    if (ticket) await this.idem.complete(ticket, e.event_id);
    this.faults.hit('api:after-complete-before-response');
    return { event_id: e.event_id, replayed: false };
  }

  /**
   * Appends the event to events.raw. Resolves only after Kafka acknowledged the batch containing it
   * (under the configured acks), rejects if that batch failed or could not be queued.
   */
  async publish(tenantId: string, e: CreateEventDto, receivedAt: Date, requestId?: string): Promise<void> {
    const encoded = encodeEvent({
      tenantId,
      event: {
        event_id: e.event_id,
        type: e.type,
        occurred_at: e.occurred_at,
        schema_version: e.schema_version,
        payload: e.payload,
      },
      receivedAt,
      // Use the caller's id for tracing only if it is safe to put in a header; otherwise make one.
      requestId: requestId && REQUEST_ID_RE.test(requestId) ? requestId : randomUUID(),
      keyMode: this.cfg.keyMode,
      // S6-F7 (step 7a): a hot tenant is keyed tenant:bucket (bucket = murmur3(event_id) mod K)
      saltBuckets: this.salting?.bucketsFor(tenantId) ?? 0,
      // S3-F7: Avro (wire format, registered schema id) unless SERIALIZATION=json. Throws SchemaUnavailableError
      // (503) before the writer id is known, AvroEncodeError (400) for a value that does not fit the schema.
      ...(this.schema.avro ? { serialize: (env, at) => this.schema.serialize(env, at) } : {}),
    });
    // S7-F8 (step 2b): the request's trace context rides in the record's headers (the micro-batcher sends later, outside
    // the request; packages/kafka-config turns it into the `events.raw publish` span); the event id and tenant are on
    // the request span, so a trace is found by event_id
    const span = trace.getActiveSpan();
    if (span?.isRecording()) {
      span.setAttributes({ 'ep.event_id': e.event_id, 'ep.tenant_id': tenantId, 'ep.event_type': e.type });
      // a forced trace (x-ep-trace: 1) leaves one info line (with its trace_id); nothing for normal traffic
      if (span.spanContext().traceState?.get('ep') === 'force') logger.info({ event_id: e.event_id, tenant_id: tenantId }, `traced event ${e.event_id} accepted for ${tenantId}`);
    }
    const before = Object.keys(encoded.headers).length;
    injectTraceHeaders(encoded.headers);
    if (Object.keys(encoded.headers).length > before) encoded.sizeBytes += 120; // traceparent + tracestate, at most
    this.queueShare?.add(tenantId); // S5-F10: per-tenant share of the producer queue
    try {
      await this.batcher.enqueue({
        message: { key: encoded.key, value: encoded.value, headers: encoded.headers },
        sizeBytes: encoded.sizeBytes,
      });
    } finally {
      this.queueShare?.done(tenantId);
    }
  }
}
