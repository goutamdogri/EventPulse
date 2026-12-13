// Forced sampling (Stage 7 step 2b): a request with `x-ep-trace: 1` is always traced, whatever the sampling ratio, and
// so is everything downstream of it.
//
//   ForcePropagator  on extract, `x-ep-trace: 1` puts FORCE_KEY into the context (it injects nothing itself)
//   ForceSampler     samples when FORCE_KEY is set or the parent's tracestate has ep=force, and then puts ep=force in
//                    the new span's tracestate and ep.force=true in its attributes. The W3C propagator carries the
//                    tracestate on every hop (HTTP, Kafka headers, outbox rows), so the downstream services' samplers
//                    see it too, and the collector's tail sampling keeps every span with ep.force=true.
//                    Anything else: parentbased(traceidratio).
import { createContextKey, trace } from '@opentelemetry/api';
import type { Attributes, Context, Link, SpanKind, TextMapGetter, TextMapPropagator, TextMapSetter } from '@opentelemetry/api';
import { TraceState } from '@opentelemetry/core';
import { ParentBasedSampler, SamplingDecision, TraceIdRatioBasedSampler } from '@opentelemetry/sdk-trace-base';
import type { Sampler, SamplingResult } from '@opentelemetry/sdk-trace-base';

export const FORCE_HEADER = 'x-ep-trace';
export const FORCE_KEY = createContextKey('eventpulse.force-trace');
const TRACESTATE_KEY = 'ep';
const TRACESTATE_FORCE = 'force';

export class ForcePropagator implements TextMapPropagator {
  inject(_context: Context, _carrier: unknown, _setter: TextMapSetter): void {
    /* the flag travels in tracestate (W3C propagator) */
  }

  extract(context: Context, carrier: unknown, getter: TextMapGetter): Context {
    const v = getter.get(carrier, FORCE_HEADER);
    const value = Array.isArray(v) ? v[0] : v;
    return value === '1' || value === 'true' ? context.setValue(FORCE_KEY, true) : context;
  }

  fields(): string[] {
    return [FORCE_HEADER];
  }
}

export function forcedIn(context: Context): boolean {
  if (context.getValue(FORCE_KEY) === true) return true;
  const parent = trace.getSpanContext(context);
  return parent?.traceState?.get(TRACESTATE_KEY) === TRACESTATE_FORCE;
}

export class ForceSampler implements Sampler {
  private readonly base: Sampler;

  constructor(readonly ratio: number) {
    this.base = new ParentBasedSampler({ root: new TraceIdRatioBasedSampler(ratio) });
  }

  shouldSample(context: Context, traceId: string, spanName: string, spanKind: SpanKind, attributes: Attributes, links: Link[]): SamplingResult {
    if (forcedIn(context)) {
      const parentState = trace.getSpanContext(context)?.traceState;
      const traceState = (parentState ?? new TraceState()).set(TRACESTATE_KEY, TRACESTATE_FORCE);
      return { decision: SamplingDecision.RECORD_AND_SAMPLED, attributes: { 'ep.force': true }, traceState };
    }
    return this.base.shouldSample(context, traceId, spanName, spanKind, attributes, links);
  }

  toString(): string {
    return `ForceSampler{x-ep-trace or tracestate ep=force, else parentbased(traceidratio=${this.ratio})}`;
  }
}
