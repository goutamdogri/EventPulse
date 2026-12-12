// S7-F8 Test plan row "Trace completeness" (step 2b): one tagged event -> a single trace that spans ingest, Kafka, the
// sinks and the processor; and the outbox chain (alert transition -> relay -> actions.pending -> notifier -> webhook)
// as one trace. Logs and exemplars point at the same trace. Report: docs/generated/trace-e2e.json.
//
// Part 1 uses the running pipeline (make up: every service started with the OpenTelemetry preload, collector on
// :4317, Tempo on :3200, Loki on :3100). Part 2 starts a rules lane (admin-api, outbox-relay, rule-engine, notifier,
// webhook-sim) with the preload through NODE_OPTIONS and produces aggregates that carry a forced trace context: the
// rule fires, and the action's whole path must be in that trace.
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parse } from 'dotenv';
import { REPO, sleep, waitFor } from '../../lifecycle/src/procs.js';
import { THRESHOLD_RULE, produce as produceAggregates, script } from '../../rules/src/harness.js';
import { NotifierLane } from '../../rules/src/notifier-harness.js';

const TEMPO = process.env.TEMPO_URL ?? 'http://localhost:3200';
const LOKI = process.env.LOKI_URL ?? 'http://localhost:3100';
const PROM = process.env.PROMETHEUS_URL ?? 'http://localhost:9090';
const REPORT = resolve(REPO, 'docs/generated/trace-e2e.json');

interface SpanRow {
  service: string;
  name: string;
  spanId: string;
  parentSpanId: string;
  links: number;
  startMs: number;
  durationMs: number;
}

/** Tempo's trace by id, flattened and sorted by start time (ms relative to the first span). */
async function fetchTrace(traceId: string): Promise<SpanRow[]> {
  const r = await fetch(`${TEMPO}/api/traces/${traceId}`);
  if (!r.ok) return [];
  const body = (await r.json()) as { batches?: any[]; resourceSpans?: any[] };
  const rows: Array<SpanRow & { start: bigint }> = [];
  const hex = (b64: string) => Buffer.from(b64 ?? '', 'base64').toString('hex');
  for (const b of body.batches ?? body.resourceSpans ?? []) {
    const service = b.resource.attributes.find((a: any) => a.key === 'service.name')?.value?.stringValue ?? '?';
    for (const ss of b.scopeSpans ?? []) {
      for (const s of ss.spans) {
        const start = BigInt(s.startTimeUnixNano);
        rows.push({ service, name: s.name, spanId: hex(s.spanId), parentSpanId: hex(s.parentSpanId), links: (s.links ?? []).length, start, startMs: 0, durationMs: Number(BigInt(s.endTimeUnixNano) - start) / 1e6 });
      }
    }
  }
  rows.sort((a, b) => (a.start < b.start ? -1 : 1));
  const t0 = rows[0]?.start ?? 0n;
  return rows.map(({ start, ...r }) => ({ ...r, startMs: Number(start - t0) / 1e6 }));
}

const has = (spans: SpanRow[], service: string, name: string | RegExp) => spans.some((s) => s.service === service && (typeof name === 'string' ? s.name === name : name.test(s.name)));

const report: Record<string, unknown> = {};
afterAll(() => {
  mkdirSync(resolve(REPORT, '..'), { recursive: true });
  writeFileSync(REPORT, `${JSON.stringify({ ...report, measured_at: new Date().toISOString() }, null, 2)}\n`);
});

describe('trace completeness (S7-F8)', () => {
  it('[S7-F8.trace-event] one event with x-ep-trace: 1: one trace through ingest, Kafka, both sinks, the processor; its log line and exemplar point at it', async () => {
    const key = parse(readFileSync(resolve(REPO, 'services/ingest-api/.env'))).API_KEYS.split(',')[0].split(':')[0];
    const eventId = randomUUID();
    const r = await fetch('http://localhost:8000/v1/events', {
      method: 'POST',
      headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json', 'x-ep-trace': '1' },
      body: JSON.stringify({ event_id: eventId, type: 'trace.e2e', occurred_at: new Date().toISOString(), schema_version: 1, payload: { v: 1 } }),
    });
    expect(r.status).toBe(202);

    // find the trace by the event id attribute (TraceQL), then wait for every hop's spans to arrive
    let traceId = '';
    await waitFor(async () => {
      const q = encodeURIComponent(`{ span.ep.event_id = "${eventId}" }`);
      const s = (await (await fetch(`${TEMPO}/api/search?q=${q}&limit=5`)).json()) as { traces?: Array<{ traceID: string }> };
      traceId = s.traces?.[0]?.traceID ?? '';
      return traceId !== '';
    }, 60_000, () => `a trace with ep.event_id=${eventId} in Tempo`);
    const want: Array<[string, string | RegExp]> = [
      ['ingest-api', 'POST /v1/events'],
      ['ingest-api', 'events.raw publish'],
      ['sink-clickhouse', 'events.raw process'],
      ['sink-clickhouse', 'events_raw flush'],
      ['sink-clickhouse', 'clickhouse.insert'],
      ['processor', 'events.raw process'],
      ['processor', 'aggregates.out publish'],
      ['sink-clickhouse', 'aggregates.out process'],
    ];
    let spans: SpanRow[] = [];
    await waitFor(async () => {
      spans = await fetchTrace(traceId);
      return want.every(([svc, name]) => has(spans, svc, name));
    }, 90_000, () => `every hop in trace ${traceId}; missing: ${want.filter(([svc, n]) => !has(spans, svc, n)).map(([s, n]) => `${s}:${n}`).join(', ')}`);

    // one trace, and the hops are parent/child: publish under the request, process under publish
    const by = (svc: string, name: string) => spans.find((s) => s.service === svc && s.name === name)!;
    expect(by('ingest-api', 'events.raw publish').parentSpanId).toBe(by('ingest-api', 'POST /v1/events').spanId);
    expect(by('sink-clickhouse', 'events.raw process').parentSpanId).toBe(by('ingest-api', 'events.raw publish').spanId);
    expect(by('processor', 'events.raw process').parentSpanId).toBe(by('ingest-api', 'events.raw publish').spanId);
    const flush = by('sink-clickhouse', 'events_raw flush');
    expect(flush.links).toBeGreaterThanOrEqual(1); // the flush links the records it wrote
    expect(spans.some((s) => s.name === 'clickhouse.insert' && s.parentSpanId === flush.spanId)).toBe(true);

    // logs: the forced trace left a line with its trace_id in Loki; metrics: an exemplar with it in Prometheus
    let lokiLines = 0;
    await waitFor(async () => {
      const now = Date.now() * 1e6;
      const u = `${LOKI}/loki/api/v1/query_range?query=${encodeURIComponent(`{service=~".+"} |= "${traceId}"`)}&start=${now - 15 * 60e9}&end=${now}&limit=50`;
      const j = (await (await fetch(u)).json()) as { data?: { result?: Array<{ values: unknown[] }> } };
      lokiLines = (j.data?.result ?? []).reduce((a, s) => a + s.values.length, 0);
      return lokiLines >= 2; // ingest-api's "traced event" and at least one consumer's "traced record"
    }, 60_000, () => `log lines with trace_id ${traceId} in Loki`);
    const ex = (await (await fetch(`${PROM}/api/v1/query_exemplars?query=http_server_request_duration_seconds_bucket&start=${Math.floor(Date.now() / 1000) - 900}&end=${Math.floor(Date.now() / 1000)}`)).json()) as { data: Array<{ exemplars: Array<{ labels: { trace_id: string } }> }> };
    const exemplar = ex.data.some((s) => s.exemplars.some((e) => e.labels.trace_id === traceId));
    expect(exemplar, 'an exemplar with the trace_id on http_server_request_duration_seconds').toBe(true);

    report.event = { event_id: eventId, trace_id: traceId, log_lines: lokiLines, exemplar, spans: spans.map(({ service, name, startMs, durationMs, links }) => ({ service, name, start_ms: +startMs.toFixed(1), duration_ms: +durationMs.toFixed(2), links })) };
    process.stderr.write(`[trace-event] trace ${traceId}: ${spans.length} spans, ${lokiLines} log lines, exemplar ${exemplar}\n`);
  });

  it('[S7-F8.trace-outbox] a rule firing on traced aggregates: rule-engine -> outbox -> relay -> actions -> notifier -> webhook in that one trace', async () => {
    const saved = process.env.NODE_OPTIONS;
    process.env.NODE_OPTIONS = `${saved ? `${saved} ` : ''}--import @eventpulse/telemetry/register`; // every process the lane spawns
    const lane = await NotifierLane.create();
    try {
      const ep = await lane.endpoint('/traced');
      await lane.rules.addRule(THRESHOLD_RULE(ep));
      // as the golden rule test does: the scripted aggregates (fixed past windows) first, then the engine reads them
      const traceId = randomBytes(16).toString('hex');
      const parent = randomBytes(8).toString('hex');
      await produceAggregates(lane.rules.topic, script(lane.tenant), { traceparent: `00-${traceId}-${parent}-01`, tracestate: 'ep=force' });
      const engine = lane.rules.engine(`trace-lock-${randomUUID().slice(0, 8)}`);
      const notifier = lane.notifier(`trace-notifier-${randomUUID().slice(0, 8)}`, { ACTIONS_TOPIC: lane.rules.actionsTopic });
      process.env.NODE_OPTIONS = saved ?? '';
      for (const p of [engine, notifier]) await waitFor(async () => (await fetch(p.url('/readyz'))).ok, 90_000, () => `${p.name} ready\n${p.log.join('').slice(-2000)}`);
      // step by step, so a stall says where: the rule fires (transitions), its action is written, the webhook gets it
      await waitFor(async () => (await lane.rules.transitions()).some((t) => t.transition === 'FIRING'), 90_000, () => `a FIRING transition\nengine: ${engine.log.join('').slice(-2500)}`);
      await waitFor(async () => (await lane.rules.actions()).length > 0, 60_000, () => 'an action row');
      await waitFor(() => lane.sim.received('/traced').length > 0, 90_000, () => `a webhook delivery\nnotifier: ${notifier.log.join('').slice(-2500)}`);

      const want: Array<[string, RegExp]> = [
        ['rule-engine', / process$/],
        ['rule-engine', /^rule-engine\.evaluate$/],
        ['outbox-relay', / publish$/],
        ['notifier', / process$/],
        ['notifier', /^POST$|^POST /],
      ];
      let spans: SpanRow[] = [];
      await waitFor(async () => {
        spans = await fetchTrace(traceId);
        return want.every(([svc, re]) => has(spans, svc, re));
      }, 90_000, () => `the outbox chain in trace ${traceId}; spans: ${spans.map((s) => `${s.service}:${s.name}`).join(', ')}`);
      const evaluate = spans.find((s) => s.name === 'rule-engine.evaluate')!;
      const relayPublish = spans.find((s) => s.service === 'outbox-relay' && / publish$/.test(s.name))!;
      const notifierProcess = spans.find((s) => s.service === 'notifier' && / process$/.test(s.name))!;
      expect(notifierProcess.parentSpanId).toBe(relayPublish.spanId); // the relay's publish -> the notifier's process
      expect(evaluate.service).toBe('rule-engine');
      report.outbox = { trace_id: traceId, spans: spans.map(({ service, name, startMs, durationMs, links }) => ({ service, name, start_ms: +startMs.toFixed(1), duration_ms: +durationMs.toFixed(2), links })) };
      process.stderr.write(`[trace-outbox] trace ${traceId}: ${spans.length} spans across ${[...new Set(spans.map((s) => s.service))].join(', ')}\n`);
    } finally {
      process.env.NODE_OPTIONS = saved ?? '';
      await lane.cleanup();
      await sleep(500);
    }
  });
});
