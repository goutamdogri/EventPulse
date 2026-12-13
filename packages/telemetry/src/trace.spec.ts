import { ROOT_CONTEXT, context, propagation, trace } from '@opentelemetry/api';
import { InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-base';
import { Registry } from '@prometheus-io/client';
import { KafkaClientMetrics } from '@eventpulse/metrics';
import { injectTraceHeaders, instrumentConsumer, instrumentProducer, traceBatch, traceContextOf } from '@eventpulse/kafka-config';
import { startTelemetry } from './sdk.js';
import { forcedIn } from './force.js';

const exporter = new InMemorySpanExporter();
const tel = startTelemetry({ service: 'test', instrument: false, spanProcessor: new SimpleSpanProcessor(exporter), env: { OTEL_TRACES_SAMPLER_ARG: '0' } })!;
const tracer = trace.getTracer('test');
const metrics = new KafkaClientMetrics(new Registry(), 'svc');
afterAll(() => tel.shutdown());
beforeEach(() => exporter.reset());

/** A root span as an HTTP request with x-ep-trace: 1 would start (ratio 0: only forcing samples). */
function forcedRequestSpan() {
  const ctx = propagation.extract(ROOT_CONTEXT, { 'x-ep-trace': '1' });
  return tracer.startSpan('POST /v1/events', {}, ctx);
}

/** A fake Kafka: producer.send stores the records; the consumer replays them to its handler. */
function fakeKafka() {
  const log: any[] = [];
  const producer = instrumentProducer({ send: async (r: any) => void log.push(r) }, metrics);
  let handler: any;
  const consumer = instrumentConsumer({ run: async (c: any) => void (handler = c), connect: async () => undefined, disconnect: async () => undefined, assignment: () => [] }, metrics, 'g');
  return { log, producer, consumer, deliver: (payload: any) => (handler.eachBatch ? handler.eachBatch(payload) : handler.eachMessage(payload)) };
}

describe('sampling', () => {
  it('ratio 0 samples nothing unless x-ep-trace: 1; the flag lands in tracestate and ep.force', () => {
    const plain = tracer.startSpan('plain', {}, ROOT_CONTEXT);
    expect(plain.isRecording()).toBe(false);
    const forced = forcedRequestSpan();
    expect(forced.spanContext().traceFlags & 1).toBe(1);
    expect(forced.spanContext().traceState?.get('ep')).toBe('force');
    forced.end();
    expect(exporter.getFinishedSpans()[0].attributes['ep.force']).toBe(true);
  });
});

describe('Kafka propagation', () => {
  it('headers round trip: inject then extract gives the same trace and span', () => {
    const span = forcedRequestSpan();
    const headers = injectTraceHeaders({}, trace.setSpan(ROOT_CONTEXT, span));
    expect(headers).toHaveProperty('traceparent');
    const back = trace.getSpanContext(traceContextOf({ ...headers, traceparent: Buffer.from(String((headers as any).traceparent)) }))!;
    expect(back.traceId).toBe(span.spanContext().traceId);
    expect(back.spanId).toBe(span.spanContext().spanId);
    span.end();
  });

  it('produce -> consume: one trace; publish is the request span\'s child, process the publish span\'s child; forcing survives the hop', async () => {
    const k = fakeKafka();
    const req = forcedRequestSpan();
    const headers = injectTraceHeaders({ request_id: 'r1' } as Record<string, unknown>, trace.setSpan(ROOT_CONTEXT, req));
    await k.producer.send({ topic: 'events.raw', messages: [{ key: 'k', value: Buffer.from('v'), headers }] });
    req.end();
    let inHandler: string | undefined;
    await k.consumer.run({ eachMessage: async () => void (inHandler = trace.getActiveSpan()?.spanContext().spanId) });
    const sent = k.log[0].messages[0];
    await k.deliver({ topic: 'events.raw', partition: 2, message: { offset: '7', headers: sent.headers } });

    const spans = exporter.getFinishedSpans();
    const byName = (n: string) => spans.find((s) => s.name === n)!;
    const [publish, process] = [byName('events.raw publish'), byName('events.raw process')];
    expect(new Set(spans.map((s) => s.spanContext().traceId)).size).toBe(1);
    expect(publish.parentSpanContext?.spanId).toBe(req.spanContext().spanId);
    expect(process.parentSpanContext?.spanId).toBe(publish.spanContext().spanId);
    expect(inHandler).toBe(process.spanContext().spanId); // the handler runs in the process span
    expect(process.attributes['ep.force']).toBe(true); // the downstream sampler saw tracestate ep=force
    expect(forcedIn(traceContextOf(sent.headers))).toBe(true);
    expect(process.attributes['messaging.kafka.offset']).toBe(7);
  });

  it('a batch with several sampled records: one batch span, parent = the last process span, links to all; unsampled records get no span', async () => {
    const k = fakeKafka();
    const reqs = [forcedRequestSpan(), forcedRequestSpan(), forcedRequestSpan()];
    const sampled = reqs.map((r) => injectTraceHeaders({} as Record<string, unknown>, trace.setSpan(ROOT_CONTEXT, r)));
    for (const r of reqs) r.end();
    await k.consumer.run({ eachBatch: async () => undefined });
    await k.deliver({ batch: { topic: 't', partition: 0, highWatermark: '10', messages: [...sampled.map((headers, i) => ({ offset: String(i), headers })), { offset: '3', headers: {} }] } });
    const spans = exporter.getFinishedSpans();
    const processSpans = spans.filter((s) => s.name === 't process');
    const batch = spans.find((s) => s.name === 't batch')!;
    expect(processSpans).toHaveLength(3);
    expect(batch.parentSpanContext?.spanId).toBe(processSpans[2].spanContext().spanId);
    expect(batch.links.map((l) => l.context.spanId).sort()).toEqual(processSpans.map((s) => s.spanContext().spanId).sort());
  });

  it('traceBatch: work on buffered records gets a span with parent + links; none sampled: no span', async () => {
    const a = forcedRequestSpan();
    const b = forcedRequestSpan();
    const headers = [a, b].map((s) => injectTraceHeaders({} as Record<string, unknown>, trace.setSpan(ROOT_CONTEXT, s)));
    a.end();
    b.end();
    let inside: string | undefined;
    await traceBatch('sink.flush', [...headers, {}], async () => void (inside = trace.getActiveSpan()?.spanContext().spanId));
    const flush = exporter.getFinishedSpans().find((s) => s.name === 'sink.flush')!;
    expect(flush.parentSpanContext?.spanId).toBe(b.spanContext().spanId);
    expect(flush.links).toHaveLength(2);
    expect(inside).toBe(flush.spanContext().spanId);
    exporter.reset();
    await traceBatch('sink.flush', [{}, undefined], async () => undefined);
    expect(exporter.getFinishedSpans()).toEqual([]);
    expect(context.active()).toBe(ROOT_CONTEXT);
  });
});
