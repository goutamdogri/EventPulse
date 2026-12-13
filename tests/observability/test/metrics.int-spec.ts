// S7-F8 (step 2a): standard metrics, the cardinality guard, and the log format, against real processes.
//   1. every service of the running pipeline (make up) and a rule-engine + notifier pair: ep_build_info, the RED
//      metrics with exactly the standard labels (route templates only), the consumers' and producers' metrics, and
//      the local cardinality guard
//   2. an ingest-api with 50 tenants: METRICS_TENANT_LABELS=off passes the CLOUD guard (every tenant series folds into
//      __all__); =on keeps per-tenant series (the local setting)
//   3. logs: every line is JSON with the base fields; at LOG_LEVEL=info a steady load writes ~0 lines per request
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { lint, parseExposition } from '../../../tools/metrics-lint/src/lint.ts';
import type { Allowlist } from '../../../tools/metrics-lint/src/lint.ts';
import { NotifierLane } from '../../rules/src/notifier-harness.js';
import { REPO, sleep, spawnSvc, waitFor, waitReady } from '../../lifecycle/src/procs.js';
import type { Proc } from '../../lifecycle/src/procs.js';

const allowlist: Allowlist = JSON.parse(readFileSync(resolve(REPO, 'tools/metrics-lint/allowlist.json'), 'utf8'));
const PIPELINE = [
  { service: 'ingest-api', port: 8000, kafka: 'producer' },
  { service: 'admin-api', port: 8020 },
  { service: 'outbox-relay', port: 8021 },
  { service: 'sink-clickhouse', port: 8030, kafka: 'consumer' },
  { service: 'processor', port: 8040, kafka: 'both' },
  { service: 'query-api', port: 8050 },
  { service: 'partition-maint', port: 8110 },
] as const;

const scrape = async (url: string) => (await fetch(url, { signal: AbortSignal.timeout(5_000) })).text();

/** The standard checks on one /metrics page. */
function expectStandard(text: string, service: string, kafka?: 'producer' | 'consumer' | 'both', withTraffic = true) {
  const samples = parseExposition(text);
  const fam = (name: string) => samples.filter((s) => s.family === name);
  const build = fam('ep_build_info');
  expect(build, `${service} ep_build_info`).toHaveLength(1);
  expect(Object.keys(build[0].labels).sort()).toEqual(['revision', 'service', 'version']);
  expect(build[0].labels.service).toBe(service);
  const reqs = fam('http_server_requests_total');
  expect(reqs.length, `${service} http_server_requests_total`).toBeGreaterThan(0);
  for (const s of reqs) {
    expect(Object.keys(s.labels).sort()).toEqual(['code', 'method', 'route', 'service']);
    expect(s.labels.route === 'other' || s.labels.route.startsWith('/'), `${service} route ${s.labels.route}`).toBe(true);
    expect(['/healthz', '/readyz', '/metrics']).not.toContain(s.labels.route);
  }
  expect(fam('http_server_request_duration_seconds').some((s) => s.labels.le === '0.05'), `${service} 0.05 s bucket`).toBe(true);
  expect(fam('http_server_requests_in_flight')).toHaveLength(1);
  if (kafka === 'producer' || kafka === 'both') expect(fam('ep_producer_records_total').length, `${service} producer metrics`).toBeGreaterThan(0);
  if (kafka === 'consumer' || kafka === 'both') {
    // record counters exist once a record arrived (labelled counters start at their first increment)
    if (withTraffic) expect(fam('ep_consumer_records_total').length, `${service} consumer metrics`).toBeGreaterThan(0);
    expect(fam('ep_consumer_assigned_partitions').length, `${service} assigned partitions`).toBeGreaterThan(0);
  }
  const r = lint(text, allowlist, 'local');
  expect(r.violations, `${service} cardinality`).toEqual([]);
}

describe('standard metrics and cardinality (S7-F8)', () => {
  it('[S7-F8.standard-metrics] every running pipeline service: build info, RED by template, Kafka metrics, local guard', async () => {
    // traffic so every RED / Kafka series exists: an accepted and a rejected event, a debug read on each service
    const key = (await import('dotenv')).parse(readFileSync(resolve(REPO, 'services/ingest-api/.env'))).API_KEYS.split(',')[0].split(':')[0];
    for (const auth of [key, 'wrong-key']) {
      await fetch('http://localhost:8000/v1/events', { method: 'POST', headers: { authorization: `Bearer ${auth}`, 'content-type': 'application/json' }, body: JSON.stringify({ event_id: randomUUID(), type: 'obs.check', occurred_at: new Date().toISOString(), schema_version: 1, payload: {} }) });
    }
    for (const s of PIPELINE) await fetch(`http://localhost:${s.port}/debug/stats`).catch(() => undefined);
    await sleep(3_000); // a sink and processor batch, an assignment poll
    for (const s of PIPELINE) expectStandard(await scrape(`http://localhost:${s.port}/metrics`), s.service, 'kafka' in s ? s.kafka : undefined);
    // the 401 from the auth middleware (answered before routing) still counts under the route template
    const ingest = parseExposition(await scrape('http://localhost:8000/metrics')).filter((x) => x.family === 'http_server_requests_total' && x.labels.code === '401');
    expect(ingest.map((x) => x.labels.route)).toEqual(['/v1/events']);
  });

  it('[S7-F8.standard-metrics-rules] rule-engine and notifier: build info, RED, consumer metrics, local guard', async () => {
    const lane = await NotifierLane.create();
    try {
      const engine = lane.rules.engine(`obs-lock-${randomUUID().slice(0, 8)}`);
      const notifier = lane.notifier(`obs-notifier-${randomUUID().slice(0, 8)}`);
      for (const p of [engine, notifier]) await waitFor(async () => (await fetch(p.url('/readyz'))).ok, 90_000, () => `${p.name} ready\n${p.log.join('').slice(-2000)}`);
      for (const p of [engine, notifier]) await fetch(p.url('/debug/stats'));
      await sleep(3_000);
      expectStandard(await scrape(engine.url('/metrics')), 'rule-engine', 'consumer', false); // the lane's topics are empty
      expectStandard(await scrape(notifier.url('/metrics')), 'notifier', 'consumer', false);
    } finally {
      await lane.cleanup();
    }
  });
});

describe('per-tenant labels: METRICS_TENANT_LABELS (S7-F8)', () => {
  const procs: Proc[] = [];
  afterAll(async () => {
    await Promise.all(procs.map((p) => p.term()));
  });

  const fiftyTenants = Array.from({ length: 50 }, (_, i) => [`obs-key-${i}-${randomUUID().slice(0, 6)}`, `obs_tenant_${i}`]);
  async function loadAllTenants(p: Proc) {
    await Promise.all(
      fiftyTenants.map(([key]) =>
        fetch(p.url('/v1/events'), { method: 'POST', headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' }, body: JSON.stringify({ event_id: randomUUID(), type: 'obs.tenants', occurred_at: new Date().toISOString(), schema_version: 1, payload: {} }) }),
      ),
    );
  }
  const ingestEnv = (labels: 'on' | 'off', topic = 'obs-unused') => ({
    DATABASE_URL: process.env.DATABASE_URL!,
    AUTH_SOURCE: 'env',
    API_KEYS: fiftyTenants.map(([k, t]) => `${k}:${t}`).join(','),
    KAFKA_TOPIC: topic,
    IDEM_ENABLED: 'false',
    SALTING: 'false',
    METRICS_TENANT_LABELS: labels,
  });

  it('[S7-F8.cardinality-cloud] 50 tenants, METRICS_TENANT_LABELS=off: every tenant series is __all__; the cloud guard passes', async () => {
    const p = spawnSvc('ingest-api', { ...ingestEnv('off'), KAFKA_TOPIC: 'events.raw' });
    procs.push(p);
    await waitReady(p);
    await loadAllTenants(p);
    const text = await scrape(p.url('/metrics'));
    const tenants = new Set(parseExposition(text).filter((s) => 'tenant' in s.labels).map((s) => s.labels.tenant));
    expect([...tenants]).toEqual(['__all__']);
    const r = lint(text, allowlist, 'cloud');
    expect(r.violations).toEqual([]);
    process.stderr.write(`[cardinality-cloud] ingest-api ${r.series} series with 50 tenants\n`);
  });

  it('[S7-F8.cardinality-local] 50 tenants, METRICS_TENANT_LABELS=on: per-tenant series, within the local caps', async () => {
    const p = spawnSvc('ingest-api', { ...ingestEnv('on'), KAFKA_TOPIC: 'events.raw' });
    procs.push(p);
    await waitReady(p);
    await loadAllTenants(p);
    const text = await scrape(p.url('/metrics'));
    const tenants = new Set(parseExposition(text).filter((s) => s.family === 'ep_ratelimit_requests_total').map((s) => s.labels.tenant));
    expect(tenants.size).toBe(50);
    expect(lint(text, allowlist, 'local').violations).toEqual([]);
    expect(lint(text, allowlist, 'cloud').violations.length).toBeGreaterThan(0); // the reason the cloud values set off
  });
});

describe('logs (S7-F8)', () => {
  it('[S7-F8.logs] every line is JSON with the base fields; at LOG_LEVEL=info 1000 requests write ~0 lines', async () => {
    const key = `obs-log-key-${randomUUID().slice(0, 6)}`;
    const p = spawnSvc('ingest-api', { DATABASE_URL: process.env.DATABASE_URL!, AUTH_SOURCE: 'env', API_KEYS: `${key}:obs_log_tenant`, KAFKA_TOPIC: 'events.raw', IDEM_ENABLED: 'false', SALTING: 'false', LOG_LEVEL: 'info', LOG_ENABLED: '' });
    try {
      await waitReady(p);
      await sleep(1_000); // startup lines out of the way
      const before = p.log.join('').split('\n').filter(Boolean).length;
      for (let i = 0; i < 20; i++) {
        await Promise.all(
          Array.from({ length: 50 }, () =>
            fetch(p.url('/v1/events'), { method: 'POST', headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' }, body: JSON.stringify({ event_id: randomUUID(), type: 'obs.logs', occurred_at: new Date().toISOString(), schema_version: 1, payload: { i } }) }),
          ),
        );
      }
      await sleep(500);
      const lines = p.log.join('').split('\n').filter(Boolean);
      const during = lines.length - before;
      process.stderr.write(`[logs] ${during} line(s) during 1000 requests at LOG_LEVEL=info\n`);
      expect(during).toBeLessThanOrEqual(2); // ~0 per request (a sampled slow request at most)
      for (const l of lines) {
        const j = JSON.parse(l);
        expect(j).toMatchObject({ service: 'ingest-api', version: expect.any(String), pod: expect.any(String), level: expect.any(String), msg: expect.any(String), ts: expect.any(String) });
      }
    } finally {
      await p.term();
    }
  });
});
