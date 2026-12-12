// The OpenTelemetry SDK of one service (Stage 7 step 2b, S7-F8). Started by the preload (register.ts) before the app
// loads, so the instrumentations patch http, pg, ioredis and undici before anything imports them.
//
// Environment
//   OTEL_SDK_DISABLED=true          no tracing at all (the API stays a no-op)
//   OTEL_EXPORTER_OTLP_ENDPOINT     the collector, OTLP gRPC (default http://localhost:4317)
//   OTEL_TRACES_SAMPLER_ARG         head sampling ratio for traces this service starts (default 0.1); x-ep-trace: 1
//                                   always samples (force.ts); a sampled parent always continues
//   DEPLOYMENT_ENVIRONMENT          resource deployment.environment (default local)
//   SERVICE_NAME / SERVICE_VERSION  resource service.name / service.version; HOSTNAME -> k8s.pod.name
//
// Spans are created only where they mean something:
//   - incoming HTTP, except /healthz, /readyz, /metrics (probes and scrapes)
//   - pg, ioredis, undici and outgoing http only inside an existing trace (requireParent): a background poll (the
//     readiness SELECT 1, a ClickHouse ping) does not start a trace of its own
//   - Kafka: packages/kafka-config's instrumented clients (the confluent client has no auto-instrumentation)
// An outgoing HTTP call to ClickHouse (CLICKHOUSE_URL's host and port) is named clickhouse.insert / clickhouse.select
// and gets db.system=clickhouse.
import { context, propagation, trace } from '@opentelemetry/api';
import { CompositePropagator, W3CTraceContextPropagator } from '@opentelemetry/core';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-grpc';
import { registerInstrumentations } from '@opentelemetry/instrumentation';
import { HttpInstrumentation } from '@opentelemetry/instrumentation-http';
import { IORedisInstrumentation } from '@opentelemetry/instrumentation-ioredis';
import { PgInstrumentation } from '@opentelemetry/instrumentation-pg';
import { UndiciInstrumentation } from '@opentelemetry/instrumentation-undici';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { BatchSpanProcessor } from '@opentelemetry/sdk-trace-base';
import type { SpanExporter, SpanProcessor } from '@opentelemetry/sdk-trace-base';
import { NodeTracerProvider } from '@opentelemetry/sdk-trace-node';
import type { ClientRequest, IncomingMessage } from 'node:http';
import { ForcePropagator, ForceSampler } from './force.js';

export interface TelemetryOptions {
  service: string;
  env?: Record<string, string | undefined>;
  /** Tests: export here instead of OTLP. */
  exporter?: SpanExporter;
  /** Tests: a SimpleSpanProcessor instead of the batching one. */
  spanProcessor?: SpanProcessor;
  /** Tests: skip the auto-instrumentations. */
  instrument?: boolean;
}

export interface Telemetry {
  provider: NodeTracerProvider;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

const UNTRACED = new Set(['/healthz', '/readyz', '/metrics']);
const FLUSH_KEY = Symbol.for('eventpulse.telemetry.flush');

export function samplerRatio(env: Record<string, string | undefined>): number {
  const raw = env.OTEL_TRACES_SAMPLER_ARG;
  const v = raw === undefined || raw === '' ? 0.1 : Number(raw);
  if (!Number.isFinite(v) || v < 0 || v > 1) throw new Error(`OTEL_TRACES_SAMPLER_ARG must be a number in [0, 1], got "${raw}"`);
  return v;
}

function clickhouseTarget(env: Record<string, string | undefined>): string | null {
  try {
    const u = new URL(env.CLICKHOUSE_URL || 'http://localhost:8123');
    return `${u.hostname}:${u.port || (u.protocol === 'https:' ? '443' : '80')}`;
  } catch {
    return null;
  }
}

export function startTelemetry(o: TelemetryOptions): Telemetry | null {
  const env = o.env ?? process.env;
  if ((env.OTEL_SDK_DISABLED ?? '').toLowerCase() === 'true') return null;
  const ratio = samplerRatio(env);
  const provider = new NodeTracerProvider({
    resource: resourceFromAttributes({
      'service.name': env.SERVICE_NAME || o.service,
      'service.version': env.SERVICE_VERSION || 'dev',
      'deployment.environment': env.DEPLOYMENT_ENVIRONMENT || 'local',
      ...(env.HOSTNAME ? { 'k8s.pod.name': env.HOSTNAME } : {}),
    }),
    sampler: new ForceSampler(ratio),
    spanProcessors: [o.spanProcessor ?? new BatchSpanProcessor(o.exporter ?? new OTLPTraceExporter({ url: env.OTEL_EXPORTER_OTLP_ENDPOINT || 'http://localhost:4317' }), { maxQueueSize: 4096, scheduledDelayMillis: 1000 })],
  });
  provider.register({ propagator: new CompositePropagator({ propagators: [new W3CTraceContextPropagator(), new ForcePropagator()] }) });

  if (o.instrument !== false) {
    const ch = clickhouseTarget(env);
    registerInstrumentations({
      tracerProvider: provider,
      instrumentations: [
        new HttpInstrumentation({
          ignoreIncomingRequestHook: (req: IncomingMessage) => UNTRACED.has((req.url ?? '/').split('?')[0]),
          requireParentforOutgoingSpans: true,
          requestHook: (span, req) => {
            if (!('getHeader' in req) || !ch) return;
            const r = req as ClientRequest;
            // the Host header is host:port for a non-default port (ClickHouse :8123)
            if (String(r.getHeader('host') ?? '') !== ch) return;
            const q = new URL(r.path, 'http://x').searchParams.get('query') ?? '';
            const verb = (q.trim().split(/\s+/)[0] || 'query').toLowerCase();
            span.updateName(`clickhouse.${verb}`);
            span.setAttribute('db.system', 'clickhouse');
            const table = /^insert\s+into\s+([\w.`"]+)/i.exec(q.trim())?.[1];
            if (table) span.setAttribute('db.collection.name', table.replace(/[`"]/g, ''));
          },
        }),
        new PgInstrumentation({ requireParentSpan: true }),
        new IORedisInstrumentation({ requireParentSpan: true }),
        new UndiciInstrumentation({ requireParentforSpans: true }),
      ],
    });
  }

  const flush = () => provider.forceFlush();
  // packages/lifecycle flushes before exit (process.exit would drop the batch processor's queue)
  (globalThis as Record<symbol, unknown>)[FLUSH_KEY] = flush;
  return { provider, flush, shutdown: () => provider.shutdown() };
}

/** The trace and span id of the active span when it is sampled (logs, exemplars). */
export function activeTraceIds(): { trace_id: string; span_id: string } | undefined {
  const sc = trace.getSpan(context.active())?.spanContext();
  return sc && sc.traceFlags & 1 ? { trace_id: sc.traceId, span_id: sc.spanId } : undefined;
}

export { context, propagation, trace };
