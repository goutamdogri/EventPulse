// S7-F1 (step 1b): liveness never depends on a dependency; readiness depends only on the critical checks.
// Six services run against the TEST databases through Toxiproxy. Cutting PgBouncer (proxy "pgbouncer") and then
// ClickHouse (proxy "ch"): /healthz stays 200 (and fast) everywhere, /readyz goes 503 only on the services whose
// critical check uses the cut dependency, and every service is ready again once the dependency is back.
import { randomUUID } from 'node:crypto';
import { createTopicNamed, deleteTopic } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { ensureProxies, envTest, setProxy, sleep, spawnSvc, viaChProxy, viaPgBouncerProxy, waitFor, waitReady } from '../src/procs.js';
import type { Proc } from '../src/procs.js';

type Dep = 'pgbouncer' | 'ch';
interface Svc {
  p: Proc;
  /** the dependencies its readiness must follow */
  critical: Dep[];
}

const svcs: Svc[] = [];
const topics: string[] = [];

beforeAll(async () => {
  await ensureProxies();
  await setProxy('pgbouncer', true);
  await setProxy('ch', true);
  const db = viaPgBouncerProxy(process.env.DATABASE_URL!);
  const ch = viaChProxy(process.env.CLICKHOUSE_URL ?? 'http://localhost:8123');
  const q = envTest('query-api');
  const apiKeys = envTest('ingest-api').API_KEYS;
  const id = randomUUID().slice(0, 8);
  const sinkTopic = await createTopicNamed(`lifecycle-sink-${id}`, 3);
  const procTopic = await createTopicNamed(`lifecycle-proc-${id}`, 3);
  const lateTopic = await createTopicNamed(`lifecycle-late-${id}`, 3);
  const aggTopic = await createTopicNamed(`lifecycle-agg-${id}`, 3);
  topics.push(sinkTopic, procTopic, lateTopic, aggTopic);

  const add = (p: Proc, critical: Dep[]) => svcs.push({ p, critical });
  // ingest-api: Kafka only (Postgres serves auth and config with caches; not readiness)
  add(spawnSvc('ingest-api', { DATABASE_URL: db, AUTH_SOURCE: 'env', API_KEYS: apiKeys, RATE_LIMIT_ENABLED: 'false', IDEM_ENABLED: 'false', SALTING: 'false' }), []);
  // query-api: ClickHouse is readiness; Postgres (api keys, AUTH_SOURCE=env here) is not
  add(spawnSvc('query-api', { DATABASE_URL: db, AUTH_SOURCE: 'env', API_KEYS: apiKeys, CLICKHOUSE_URL: ch, CLICKHOUSE_DB: q.CLICKHOUSE_DB, CLICKHOUSE_QUERY_USER: q.CLICKHOUSE_QUERY_USER, CLICKHOUSE_QUERY_PASSWORD: q.CLICKHOUSE_QUERY_PASSWORD, CURSOR_SECRET: q.CURSOR_SECRET, FRESHNESS_PROBE: 'false' }), ['ch']);
  // admin-api: Postgres is readiness
  add(spawnSvc('admin-api', { DATABASE_URL: db, ADMIN_API_KEY: `lifecycle-admin-${randomUUID()}`, HEARTBEAT_INTERVAL_MS: '0' }), ['pgbouncer']);
  // outbox-relay: Postgres is readiness (publishing off: the test database's outbox must not reach real topics)
  add(spawnSvc('outbox-relay', { DATABASE_URL: db, RELAY_SOURCES: 'single', OUTBOX_RELAY_ENABLED: 'false' }), ['pgbouncer']);
  // sink-clickhouse: ClickHouse is readiness; Postgres (dlq_meta) is not
  add(spawnSvc('sink-clickhouse', { DATABASE_URL: db, CLICKHOUSE_URL: ch, SINK_ROLES: 'raw', CONSUMER_TOPIC: sinkTopic, CONSUMER_GROUP_ID: `lifecycle-sink-${id}`, LAG_POLL_MS: '0' }, 'METRICS_PORT'), ['ch']);
  // processor: joined + restored is readiness; once restored, a Postgres outage shows in its checkpoint metrics, not here
  add(spawnSvc('processor', { DATABASE_URL: db, CONSUMER_TOPIC: procTopic, CONSUMER_GROUP_ID: `lifecycle-proc-${id}`, PROCESSOR_ID: `lifecycle-${id}`, LATE_TOPIC: lateTopic, AGG_TOPIC: aggTopic, LAG_POLL_MS: '0' }, 'METRICS_PORT'), []);
  await Promise.all(svcs.map((s) => waitReady(s.p, 90_000)));
});

afterAll(async () => {
  await setProxy('pgbouncer', true).catch(() => undefined);
  await setProxy('ch', true).catch(() => undefined);
  await Promise.all(svcs.map((s) => s.p.term()));
  for (const t of topics) await deleteTopic(t);
});

async function healthzFast(s: Svc): Promise<number> {
  const t0 = performance.now();
  const status = await s.p.status('/healthz');
  const ms = performance.now() - t0;
  expect(status, `${s.p.name} /healthz`).toBe(200);
  return ms;
}

async function cutAndCheck(dep: Dep) {
  await setProxy(dep, false);
  try {
    // background checks refresh every 2 s with a 1.5 s timeout: within ~6 s every dependent service must say 503
    const dependent = svcs.filter((s) => s.critical.includes(dep));
    await waitFor(async () => (await Promise.all(dependent.map((s) => s.p.status('/readyz')))).every((st) => st === 503), 15_000, () => `${dep} cut: ${dependent.map((s) => s.p.name).join(', ')} to report 503`);
    await sleep(3_000); // and stay so; the others must stay ready through it
    for (const s of svcs) {
      const ready = await s.p.status('/readyz');
      expect(ready, `${s.p.name} /readyz with ${dep} cut`).toBe(s.critical.includes(dep) ? 503 : 200);
      const ms = await healthzFast(s);
      expect(ms, `${s.p.name} /healthz latency with ${dep} cut`).toBeLessThan(250);
      expect(s.p.alive(), `${s.p.name} still running`).toBe(true);
    }
    const body = await svcs.find((s) => s.critical.includes(dep))!.p.json('/readyz');
    expect(body.status).toBe('not_ready');
    expect(Object.values(body.checks as Record<string, { ok: boolean; detail?: string }>).some((c) => !c.ok && !!c.detail)).toBe(true);
  } finally {
    await setProxy(dep, true);
  }
  await Promise.all(svcs.map((s) => waitReady(s.p, 60_000)));
}

describe('liveness independence (S7-F1)', () => {
  it('[S7-F1.liveness-pg] PgBouncer cut: /healthz 200 everywhere; /readyz 503 only on admin-api and outbox-relay; all ready again after', async () => {
    await cutAndCheck('pgbouncer');
  });

  it('[S7-F1.liveness-ch] ClickHouse cut: /healthz 200 everywhere; /readyz 503 only on query-api and sink-clickhouse; all ready again after', async () => {
    await cutAndCheck('ch');
  });
});
