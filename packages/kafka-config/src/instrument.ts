// Standard Kafka client metrics for every producer and consumer of a process (Stage 7 step 2a, S7-F8).
//
// A service calls instrumentKafkaClients(registry, service) once at startup, before it creates its clients; from then
// on createKafka() returns a client whose producers and consumers record packages/metrics' KafkaClientMetrics:
//   producer.send()               ep_producer_records_total{topic,outcome}, ep_producer_ack_duration_seconds{topic}
//   consumer.run({ eachBatch })   ep_consumer_records_total{topic,outcome}, ep_consumer_batch_duration_seconds{topic},
//                                 ep_consumer_lag{topic,partition} (high watermark - next offset after the batch)
//   consumer.run({ eachMessage }) records and duration (no high watermark there, so no lag)
//   assignment (polled every 2 s) ep_consumer_rebalances_total{group,reason}, ep_consumer_assigned_partitions{group}
// The service code is unchanged: no consumer or producer had to be touched, and a new one is covered by default.
//
// Traces across Kafka (Stage 7 step 2b; @opentelemetry/api only: a no-op until packages/telemetry's SDK is started):
//   produce  a record whose headers carry a SAMPLED trace context (ingest puts the request's there, the outbox relay
//            the writer's, the processor its contributing event's), or, without one, the active context: a
//            `<topic> publish` span (PRODUCER) is its child, and the record's traceparent is rewritten to that span
//   consume  per sampled record a `<topic> process` span (CONSUMER) whose PARENT is the producer's context, so one
//            event's trace continues across the hop; the record's traceparent is rewritten to the process span (code
//            that reads the headers later, e.g. a timer flush, continues from there); one `<topic> batch` span links
//            every process span of the batch (an operation over many records has many parents: one parent, the last
//            sampled record, and links to the rest, at most 10) and the handler runs inside it, so its own spans
//            (ClickHouse inserts, pg, an outbox write) belong to the trace
//   traceBatch(name, headers[], fn)   the same parent + links rule for work done later on buffered records
import { KafkaClientMetrics } from '@eventpulse/metrics';
import { getLogger } from '@eventpulse/logger';
import { ROOT_CONTEXT, SpanKind, SpanStatusCode, context, propagation, trace } from '@opentelemetry/api';
import type { Context, Link, Span, TextMapGetter, TextMapSetter } from '@opentelemetry/api';
import type { Registry } from '@prometheus-io/client';

let metrics: KafkaClientMetrics | null = null;

export function instrumentKafkaClients(registry: Registry, service: string): KafkaClientMetrics {
  metrics = new KafkaClientMetrics(registry, service);
  return metrics;
}

/** Tests: stop instrumenting new clients. */
export function resetKafkaInstrumentation(): void {
  metrics = null;
}

export const kafkaInstrumentation = (): KafkaClientMetrics | null => metrics;

const seconds = (t0: bigint) => Number(process.hrtime.bigint() - t0) / 1e9;

// ------------------------------------------------------------------------------------------------- trace context
const tracer = () => trace.getTracer('eventpulse.kafka');
const MAX_LINKS = 10;
type Headers = Record<string, unknown>;

const getter: TextMapGetter<Headers> = {
  keys: (c) => Object.keys(c ?? {}),
  get: (c, key) => {
    const v = c?.[key];
    if (v === undefined || v === null) return undefined;
    if (Array.isArray(v)) return v.map((x) => String(x));
    return Buffer.isBuffer(v) ? v.toString() : String(v);
  },
};
const setter: TextMapSetter<Headers> = { set: (c, key, value) => void (c[key] = value) };

/** The trace context a record's headers carry (ROOT when none). */
export function traceContextOf(headers: Headers | undefined): Context {
  return headers ? propagation.extract(ROOT_CONTEXT, headers, getter) : ROOT_CONTEXT;
}

/** Write a context (default: the active one) into record headers: traceparent / tracestate. */
export function injectTraceHeaders<H extends Record<string, unknown>>(headers: H, ctx: Context = context.active()): H {
  propagation.inject(ctx, headers as Headers, setter);
  return headers;
}

export const isSampled = (ctx: Context): boolean => ((trace.getSpanContext(ctx)?.traceFlags ?? 0) & 1) === 1;

/**
 * Run fn in a span over records buffered earlier (a flush, an insert): parent = the last sampled record's context,
 * links to the others (at most 10). Without a sampled record, fn runs as it is (no span).
 */
export async function traceBatch<T>(name: string, headers: Array<Headers | undefined>, fn: () => Promise<T>, attributes: Record<string, string | number> = {}): Promise<T> {
  const sampled = headers.map(traceContextOf).filter(isSampled);
  if (sampled.length === 0) return fn();
  const links: Link[] = sampled.slice(-MAX_LINKS).map((c) => ({ context: trace.getSpanContext(c)! }));
  const span = tracer().startSpan(name, { links, attributes: { 'messaging.batch.message_count': headers.length, ...attributes } }, sampled[sampled.length - 1]);
  try {
    return await context.with(trace.setSpan(context.active(), span), fn);
  } catch (e) {
    span.recordException(e as Error);
    span.setStatus({ code: SpanStatusCode.ERROR, message: (e as Error).message });
    throw e;
  } finally {
    span.end();
  }
}

function endAll(spans: Span[], error?: unknown) {
  for (const s of spans) {
    if (error) s.setStatus({ code: SpanStatusCode.ERROR, message: (error as Error)?.message });
    s.end();
  }
}

interface SendRecord {
  topic: string;
  messages: unknown[];
}

export function instrumentProducer<P extends { send: (r: any) => Promise<any> }>(p: P, m: KafkaClientMetrics): P {
  const send = p.send.bind(p);
  p.send = (async (record: SendRecord) => {
    const t0 = process.hrtime.bigint();
    const n = record?.messages?.length ?? 0;
    const spans: Span[] = [];
    for (const msg of (record?.messages ?? []) as Array<{ headers?: Headers }>) {
      msg.headers ??= {};
      let parent = traceContextOf(msg.headers);
      if (!trace.getSpanContext(parent)) parent = context.active();
      if (!isSampled(parent)) continue;
      const span = tracer().startSpan(`${record.topic} publish`, { kind: SpanKind.PRODUCER, attributes: { 'messaging.system': 'kafka', 'messaging.destination.name': record.topic, 'messaging.operation.type': 'send' } }, parent);
      injectTraceHeaders(msg.headers, trace.setSpan(parent, span));
      spans.push(span);
    }
    try {
      const r = await send(record);
      m.producerRecords.labels(m.service, record.topic, 'ok').inc(n);
      m.producerAck.labels(m.service, record.topic).observe(seconds(t0));
      endAll(spans);
      return r;
    } catch (e) {
      m.producerRecords.labels(m.service, record.topic, 'error').inc(n);
      endAll(spans, e);
      throw e;
    }
  }) as P['send'];
  return p;
}

/**
 * The spans of consumed records: a `<topic> process` span per sampled record (parent = the producer's context; the
 * record's traceparent is rewritten to it), and, when there is more than one, a `<topic> batch` span (parent = the last
 * process span, links to the others). `run` is the context the handler runs in.
 */
export function consumeSpans(topic: string, partition: number, messages: Array<{ headers?: Headers; offset?: string }>): { spans: Span[]; run: Context } {
  const spans: Span[] = [];
  const process: Span[] = [];
  for (const msg of messages) {
    const ctx = traceContextOf(msg.headers);
    if (!isSampled(ctx)) continue;
    const span = tracer().startSpan(`${topic} process`, { kind: SpanKind.CONSUMER, attributes: { 'messaging.system': 'kafka', 'messaging.destination.name': topic, 'messaging.operation.type': 'process', 'messaging.destination.partition.id': String(partition), ...(msg.offset ? { 'messaging.kafka.offset': Number(msg.offset) } : {}) } }, ctx);
    msg.headers ??= {};
    injectTraceHeaders(msg.headers, trace.setSpan(ctx, span));
    process.push(span);
    // a forced trace (x-ep-trace: 1) leaves one info line per hop, in its span (the line carries trace_id: Grafana
    // links it to the trace); nothing for normal traffic
    if (trace.getSpanContext(ctx)?.traceState?.get('ep') === 'force') {
      context.with(trace.setSpan(ctx, span), () => getLogger().info({ topic, partition, offset: msg.offset }, `traced record ${topic}[${partition}]@${msg.offset ?? '?'}`));
    }
  }
  if (process.length === 0) return { spans, run: context.active() };
  spans.push(...process);
  const last = trace.setSpan(context.active(), process[process.length - 1]);
  if (process.length === 1) return { spans, run: last };
  const batch = tracer().startSpan(`${topic} batch`, { links: process.slice(-MAX_LINKS).map((s) => ({ context: s.spanContext() })), attributes: { 'messaging.batch.message_count': messages.length, 'messaging.destination.name': topic } }, last);
  spans.push(batch);
  return { spans, run: trace.setSpan(context.active(), batch) };
}

/** Assigned partitions per (group, consumer instance), summed into the gauge per group. */
const assignedByGroup = new Map<string, Map<object, number>>();

function setAssigned(m: KafkaClientMetrics, group: string, owner: object, n: number | null) {
  const per = assignedByGroup.get(group) ?? new Map<object, number>();
  if (n === null) per.delete(owner);
  else per.set(owner, n);
  assignedByGroup.set(group, per);
  m.assigned.labels(m.service, group).set([...per.values()].reduce((a, b) => a + b, 0));
}

export function instrumentConsumer<C extends { run: (cfg: any) => Promise<any>; connect: () => Promise<any>; disconnect: () => Promise<any>; assignment: () => Array<{ topic: string; partition: number }> }>(
  c: C,
  m: KafkaClientMetrics,
  group: string,
  pollMs = 2_000,
): C {
  const run = c.run.bind(c);
  c.run = ((cfg: any) =>
    run({
      ...cfg,
      ...(cfg?.eachBatch
        ? {
            eachBatch: async (payload: any) => {
              const b = payload.batch;
              const t0 = process.hrtime.bigint();
              const n = b.messages?.length ?? 0;
              const { spans, run } = consumeSpans(b.topic, b.partition, b.messages ?? []);
              try {
                const r = await context.with(run, () => cfg.eachBatch(payload));
                m.consumerRecords.labels(m.service, b.topic, 'ok').inc(n);
                endAll(spans);
                return r;
              } catch (e) {
                m.consumerRecords.labels(m.service, b.topic, 'error').inc(n);
                endAll(spans, e);
                throw e;
              } finally {
                m.consumerBatch.labels(m.service, b.topic).observe(seconds(t0));
                if (n > 0 && b.highWatermark !== undefined && b.highWatermark !== null) {
                  const next = Number(b.messages[n - 1].offset) + 1;
                  m.consumerLag.labels(m.service, b.topic, String(b.partition)).set(Math.max(0, Number(b.highWatermark) - next));
                }
              }
            },
          }
        : {}),
      ...(cfg?.eachMessage
        ? {
            eachMessage: async (payload: any) => {
              const t0 = process.hrtime.bigint();
              const { spans, run } = consumeSpans(payload.topic, payload.partition, payload.message ? [payload.message] : []);
              try {
                const r = await context.with(run, () => cfg.eachMessage(payload));
                m.consumerRecords.labels(m.service, payload.topic, 'ok').inc();
                endAll(spans);
                return r;
              } catch (e) {
                m.consumerRecords.labels(m.service, payload.topic, 'error').inc();
                endAll(spans, e);
                throw e;
              } finally {
                m.consumerBatch.labels(m.service, payload.topic).observe(seconds(t0));
              }
            },
          }
        : {}),
    })) as C['run'];

  let timer: NodeJS.Timeout | undefined;
  let prev = new Set<string>();
  const poll = () => {
    let now: Set<string>;
    try {
      now = new Set(c.assignment().map((a) => `${a.topic}:${a.partition}`));
    } catch {
      return; // not connected (yet)
    }
    const added = [...now].filter((k) => !prev.has(k)).length;
    const removed = [...prev].filter((k) => !now.has(k)).length;
    if (added > 0) m.rebalances.labels(m.service, group, 'assign').inc();
    if (removed > 0) m.rebalances.labels(m.service, group, 'revoke').inc();
    prev = now;
    setAssigned(m, group, c, now.size);
  };
  const connect = c.connect.bind(c);
  c.connect = (async () => {
    const r = await connect();
    if (!timer) {
      timer = setInterval(poll, pollMs);
      timer.unref?.();
    }
    return r;
  }) as C['connect'];
  const disconnect = c.disconnect.bind(c);
  c.disconnect = (async () => {
    if (timer) clearInterval(timer);
    timer = undefined;
    setAssigned(m, group, c, null);
    return disconnect();
  }) as C['disconnect'];
  return c;
}

/** The consumer group of a consumer config (KafkaJS-compatible or librdkafka style). */
export const groupOfConfig = (config: any): string => String(config?.kafkaJS?.groupId ?? config?.['group.id'] ?? 'unknown');
