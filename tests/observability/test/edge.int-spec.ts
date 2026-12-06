// S7-F6 (step 5) live, against make up (compose, Envoy on :8080, stats on :9902): every edge setting that can be
// exercised on one machine. Report: docs/generated/edge.json.
//   keep-alive      steady load: upstream connections reused, none closed by Node first (Envoy 60 s < Node 65 s)
//   health checks   a second ingest-api drains on SIGTERM (readiness false while it still serves, as preStop gives
//                   in Kubernetes): Envoy stops sending before it closes; the client sees no error
//   outlier         a second ingest-api answers 500 (fault injector): ejected after 5; the client's errors bounded
//   retries         ingest behind a dead endpoint (test route, round robin): with Idempotency-Key a connect failure is
//                   retried (all 202), without one it is not
//   timeouts        ingest behind Toxiproxy with 3 s of latency (test route): 504 at the 2 s route timeout
//   body limits     above ingest's BODY_LIMIT the API's 413; above Envoy's max_request_bytes Envoy's own 413
//   h2c             HTTP/2 without TLS (prior knowledge) to the same port
//   overhead        p50 / p99 direct (:8000) vs through Envoy (:8080), recorded
import { randomUUID } from 'node:crypto';
import { readFileSync, mkdirSync, writeFileSync } from 'node:fs';
import { connect } from 'node:http2';
import { resolve } from 'node:path';
import { parse } from 'dotenv';
import { constantLoad, summarize } from '../../lifecycle/src/load.js';
import { REPO, sleep, spawnSvc, waitFor } from '../../lifecycle/src/procs.js';

const EDGE = 'http://localhost:8080';
const STATS = 'http://localhost:9902';
const TOXI = 'http://localhost:8474';
const report: Record<string, unknown> = {};
const [KEY, TENANT] = (() => {
  const pair = parse(readFileSync(resolve(REPO, 'services/ingest-api/.env'))).API_KEYS.split(',').map((p) => p.trim().split(':')).find(([, t]) => !t.startsWith('__'))!;
  return pair as [string, string];
})();

async function stat(name: string): Promise<number> {
  const t = await (await fetch(`${STATS}/stats?filter=${encodeURIComponent(`^${name.replace(/\./g, '\\.')}$`)}`)).text();
  const m = /:\s*(\d+)/.exec(t);
  return m ? Number(m[1]) : NaN;
}
const event = (type = 'edge.test') => JSON.stringify({ event_id: randomUUID(), type, occurred_at: new Date().toISOString(), schema_version: 1, payload: { v: 1 } });
const post = (url: string, headers: Record<string, string> = {}, body = event()) =>
  fetch(url, { method: 'POST', headers: { authorization: `Bearer ${KEY}`, 'content-type': 'application/json', ...headers }, body });
const pct = (xs: number[], p: number) => { const s = [...xs].sort((a, b) => a - b); return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)]; };

/** A second ingest-api on :8001 (Envoy's compose upstream list has it), same key, settings like :8000. */
function secondIngest(extra: Record<string, string> = {}) {
  return spawnSvc('ingest-api', { PORT: '8001', DATABASE_URL: process.env.DATABASE_URL!, AUTH_SOURCE: 'env', API_KEYS: `${KEY}:${TENANT}`, LOG_LEVEL: 'warn', ...extra });
}
const healthyIngest = () => stat('cluster.ingest.membership_healthy');
/** stop the second instance and wait until Envoy no longer counts it (the next test starts from :8000 alone) */
async function stopSecond(p: ReturnType<typeof secondIngest>) {
  await p.term();
  await waitFor(async () => (await healthyIngest()) === 1, 20_000, () => 'Envoy removed :8001 after it stopped');
}

afterAll(() => {
  const f = resolve(REPO, 'docs/generated/edge.json');
  mkdirSync(resolve(f, '..'), { recursive: true });
  writeFileSync(f, `${JSON.stringify({ ...report, measured_at: new Date().toISOString() }, null, 2)}\n`);
});

describe('edge: Envoy (S7-F6)', () => {
  beforeAll(async () => {
    await waitFor(async () => (await fetch(`${STATS}/ready`).catch(() => null))?.ok === true, 30_000, () => 'Envoy ready on :9902 (make up)');
    await waitFor(async () => (await healthyIngest()) >= 1, 30_000, () => 'Envoy sees ingest-api :8000 healthy');
  });

  it('[S7-F6.keepalive] steady load: upstream connections are reused; Node never closes one first', async () => {
    const cx0 = await stat('cluster.ingest.upstream_cx_total');
    const remote0 = await stat('cluster.ingest.upstream_cx_destroy_remote');
    const out = await constantLoad({ port: 8080, apiKey: KEY, rate: 200, durationMs: 20_000, tenantType: 'edge.keepalive' });
    const s = summarize(out);
    const cx = (await stat('cluster.ingest.upstream_cx_total')) - cx0;
    const remote = (await stat('cluster.ingest.upstream_cx_destroy_remote')) - remote0;
    report.keepalive = { requests: out.length, outcomes: s, upstream_connections_opened: cx, closed_by_upstream: remote };
    // every request answered by ingest-api (202, or 429 when the tenant's own rate limit applies): none failed at the edge
    expect(Object.keys(s).filter((k) => k !== '202' && k !== '429')).toEqual([]);
    expect(remote).toBe(0);
    expect(cx).toBeLessThan(out.length / 20); // 4 000 requests over a few dozen reused connections at most
  });

  it('[S7-F6.health] an instance that drains leaves the pool before it closes: no client error', async () => {
    const p = secondIngest({ SHUTDOWN_READINESS_DELAY_MS: '5000' });
    try {
      await waitFor(async () => (await healthyIngest()) === 2, 60_000, () => `Envoy sees :8001 healthy\n${p.log.join('').slice(-1500)}`);
      const load = constantLoad({ port: 8080, apiKey: KEY, rate: 100, durationMs: 20_000, tenantType: 'edge.health' });
      await sleep(5_000);
      const t = Date.now();
      p.proc.kill('SIGTERM');
      await waitFor(async () => (await healthyIngest()) === 1, 15_000, () => 'Envoy marks :8001 unhealthy');
      const removedMs = Date.now() - t;
      const s = summarize(await load);
      report.health = { removed_after_ms: removedMs, outcomes: s };
      expect(Object.keys(s)).toEqual(['202']);
      expect(removedMs).toBeLessThan(6_000); // 2 s interval x 2 failures (+ jitter)
    } finally {
      await stopSecond(p);
    }
  });

  it('[S7-F6.outlier] an instance answering 500 is ejected after 5; the client sees a bounded number of errors', async () => {
    const p = secondIngest({ DEBUG_FAULTS: 'true', FAULT_ERRORS: 'api:before-produce=EINJECTEDx*' });
    try {
      await waitFor(async () => (await healthyIngest()) === 2, 60_000, () => `:8001 healthy\n${p.log.join('').slice(-1500)}`);
      const e0 = await stat('cluster.ingest.outlier_detection.ejections_enforced_total');
      const out = await constantLoad({ port: 8080, apiKey: KEY, rate: 50, durationMs: 8_000, tenantType: 'edge.outlier' });
      const ejected = (await stat('cluster.ingest.outlier_detection.ejections_enforced_total')) - e0;
      const failed = out.filter((o) => o.status === 500);
      const windowMs = failed.length ? failed[failed.length - 1].at - failed[0].at : 0;
      report.outlier = { requests: out.length, errors_500: failed.length, errors_within_ms: windowMs, ejections: ejected, outcomes: summarize(out) };
      // ejected once (5 consecutive 500s; a sequential probe ejects after exactly 5), and the errors stop: under load
      // a few more arrive while the ejection reaches Envoy's workers, all within a short window, none after it
      expect(ejected).toBe(1);
      expect(failed.length).toBeGreaterThanOrEqual(5);
      expect(windowMs).toBeLessThan(2_000);
      expect(failed.length).toBeLessThan(out.length / 4);
    } finally {
      await stopSecond(p);
    }
  });

  it('[S7-F6.retries] a connect failure is retried only for a request with an Idempotency-Key', async () => {
    const r0 = await stat('cluster.ingest_retry_test.upstream_rq_retry');
    const withKey: number[] = [];
    const without: number[] = [];
    // separate batches: interleaved, round robin would hand every keyed request the live host and every other one the
    // dead one (a fixed pattern that never exercises the retry)
    for (let i = 0; i < 30; i++) withKey.push((await post(`${EDGE}/_edge-test/retry/v1/events`, { 'idempotency-key': randomUUID() })).status);
    for (let i = 0; i < 30; i++) without.push((await post(`${EDGE}/_edge-test/retry/v1/events`)).status);
    const retried = (await stat('cluster.ingest_retry_test.upstream_rq_retry')) - r0;
    const count = (xs: number[]) => xs.reduce<Record<string, number>>((a, s) => ((a[s] = (a[s] ?? 0) + 1), a), {});
    report.retries = { with_idempotency_key: count(withKey), without_key: count(without), retried };
    expect(withKey.every((s) => s === 202)).toBe(true);
    expect(without.filter((s) => s === 503).length).toBeGreaterThanOrEqual(10); // round robin: about every other one
    expect(retried).toBeGreaterThanOrEqual(10);
  });

  it('[S7-F6.timeouts] an upstream slower than the route timeout gets a fast 504', async () => {
    await fetch(`${TOXI}/proxies/edge-ingest`, { method: 'DELETE' });
    const created = await fetch(`${TOXI}/proxies`, { method: 'POST', body: JSON.stringify({ name: 'edge-ingest', listen: '0.0.0.0:18000', upstream: 'host.docker.internal:8000', enabled: true }) });
    expect(created.ok).toBe(true);
    try {
      expect((await post(`${EDGE}/_edge-test/slow/v1/events`)).status).toBe(202); // through the proxy, no toxic
      await fetch(`${TOXI}/proxies/edge-ingest/toxics`, { method: 'POST', body: JSON.stringify({ name: 'slow', type: 'latency', stream: 'downstream', attributes: { latency: 3_000 } }) });
      const t = performance.now();
      const r = await post(`${EDGE}/_edge-test/slow/v1/events`);
      const ms = performance.now() - t;
      report.timeouts = { route_timeout_ms: 2_000, injected_latency_ms: 3_000, status: r.status, answered_after_ms: Math.round(ms) };
      expect(r.status).toBe(504);
      expect(ms).toBeGreaterThan(1_900);
      expect(ms).toBeLessThan(2_600);
    } finally {
      await fetch(`${TOXI}/proxies/edge-ingest`, { method: 'DELETE' });
    }
  });

  it('[S7-F6.limits] the API answers 413 above its BODY_LIMIT; Envoy answers 413 above max_request_bytes', async () => {
    const big = (bytes: number) => JSON.stringify({ event_id: randomUUID(), type: 'edge.big', occurred_at: new Date().toISOString(), schema_version: 1, payload: { s: 'x'.repeat(bytes) } });
    const api = await post(`${EDGE}/v1/events`, {}, big(100 * 1024));
    const edge = await post(`${EDGE}/v1/events`, {}, big(1_200 * 1024));
    report.limits = { body_100KiB: { status: api.status, from: api.headers.get('server') ?? (await api.text()).slice(0, 60) }, body_1_2MiB: { status: edge.status, body: (await edge.text()).slice(0, 60) } };
    expect(api.status).toBe(413);
    expect(edge.status).toBe(413);
  });

  it('[S7-F6.h2c] HTTP/2 without TLS (prior knowledge) works on the same port', async () => {
    const session = connect(EDGE);
    try {
      const statuses: number[] = [];
      const t = performance.now();
      await Promise.all(
        Array.from({ length: 50 }, () =>
          new Promise<void>((done, fail) => {
            const req = session.request({ ':method': 'POST', ':path': '/v1/events', authorization: `Bearer ${KEY}`, 'content-type': 'application/json' });
            req.on('response', (h) => statuses.push(Number(h[':status'])));
            req.on('error', fail);
            req.on('end', () => done());
            req.resume();
            req.end(event('edge.h2c'));
          }),
        ),
      );
      const counts = statuses.reduce<Record<string, number>>((a, s) => ((a[s] = (a[s] ?? 0) + 1), a), {});
      report.h2c = { requests: 50, statuses: counts, ms_for_50_concurrent_on_one_connection: Math.round(performance.now() - t) };
      // all answered over HTTP/2 by ingest-api: 202, or 429 when 50 at once exceed the tenant's burst
      expect(statuses).toHaveLength(50);
      expect(statuses.filter((s) => s !== 202 && s !== 429)).toEqual([]);
      expect(counts['202']).toBeGreaterThan(0);
    } finally {
      session.close();
    }
  });

  it('[S7-F6.overhead] p50 / p99 direct vs through Envoy at a fixed rate (recorded)', async () => {
    const rounds: Record<string, { p50: number[]; p99: number[] }> = { direct: { p50: [], p99: [] }, envoy: { p50: [], p99: [] } };
    for (let i = 0; i < 2; i++) {
      for (const [name, port] of [['direct', 8000], ['envoy', 8080]] as const) {
        const ms = (await constantLoad({ port, apiKey: KEY, rate: 200, durationMs: 15_000, tenantType: 'edge.overhead' })).filter((o) => o.status === 202).map((o) => o.ms!);
        rounds[name].p50.push(pct(ms, 50));
        rounds[name].p99.push(pct(ms, 99));
      }
    }
    const med = (xs: number[]) => +pct(xs, 50).toFixed(2);
    report.overhead = { rate_per_s: 200, seconds_per_round: 15, rounds: 2, direct: { p50_ms: med(rounds.direct.p50), p99_ms: med(rounds.direct.p99) }, envoy: { p50_ms: med(rounds.envoy.p50), p99_ms: med(rounds.envoy.p99) } };
    process.stderr.write(`[edge-overhead] ${JSON.stringify(report.overhead)}\n`);
    expect(med(rounds.envoy.p50) - med(rounds.direct.p50)).toBeLessThan(5); // a local proxy hop costs well under 5 ms at the median
  });
});
