// S5-F4 (step 6): the limiter's failure policy against a real Redis through Toxiproxy ("redis": localhost:16379 ->
// redis:6379, `make toxiproxy`), and a Sentinel failover under load. Only the limiter uses Redis here
// (IDEM_ENABLED=false, USAGE_COUNTERS=false), so what is measured is the limiter alone. Tenant: key_a -> tenant_a
// with the default limits (100/s, burst 200; AUTH_SOURCE=env).
//
//   latency 50 ms, LIMITER_TIMEOUT_MS 5  -> requests stay fast, fallback{reason=timeout}, decisions from local
//   Redis cut                            -> open: all accepted; closed: 503 limiter_unavailable + /readyz 503;
//                                           local: the node enforces 1/3 of the limit
//   recovery                             -> breaker closes, decisions from Redis again
//   Sentinel failover during 20 s        -> local: no request fails; time back to Redis recorded
//
// Measurements: docs/generated/limiter-failure.json.
import { Test } from '@nestjs/testing';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { randomUUID } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import request from 'supertest';
import { Redis } from 'ioredis';
import { AppModule } from '../src/app.module.js';
import { configureApp } from '../src/bootstrap.js';

const TOXI = process.env.TOXI_URL ?? 'http://localhost:8474';
const VIA_PROXY = 'redis://localhost:16379/15';
const REPORT = resolve(import.meta.dirname, '../../../docs/generated/limiter-failure.json');
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function toxi(path: string, method: string, body?: object) {
  const r = await fetch(`${TOXI}${path}`, { method, headers: { 'content-type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  if (!r.ok && r.status !== 404) throw new Error(`toxiproxy ${method} ${path}: ${r.status} ${await r.text()}`);
}
const setRedisProxy = (enabled: boolean) => toxi('/proxies/redis', 'POST', { enabled });
const addLatency = (ms: number) => toxi('/proxies/redis/toxics', 'POST', { name: 'limiter_latency', type: 'latency', stream: 'downstream', attributes: { latency: ms, jitter: 0 } });
const removeLatency = () => toxi('/proxies/redis/toxics/limiter_latency', 'DELETE');

function record(name: string, value: Record<string, unknown>) {
  let all: Record<string, unknown> = {};
  try {
    all = JSON.parse(readFileSync(REPORT, 'utf8'));
  } catch {
    /* first run */
  }
  all[name] = { ...value, measured_at: new Date().toISOString() };
  writeFileSync(REPORT, `${JSON.stringify(all, null, 2)}\n`);
}

const BASE_ENV = {
  // Stage 6: this suite is about the single "ep-main" limiter (Toxiproxy "redis", Sentinel failover). The ring's
  // per-node failure is tests/sharding/test/redis-ring.int-spec.ts ("a ring node cut").
  REDIS_RINGS: 'off',
  RATE_LIMIT_ENABLED: 'true',
  IDEM_ENABLED: 'false',
  USAGE_COUNTERS: 'false',
  LIMITER_TIMEOUT_MS: '5',
  LIMITER_BREAKER_FAILURES: '5',
  LIMITER_BREAKER_PROBE_MS: '300',
  LIMITER_EXPECTED_NODES: '3',
  TENANT_BULKHEAD: 'false', // S5-F10's per-tenant in-flight cap (64) would refuse the concurrent bursts first
};

async function startApp(env: Record<string, string>) {
  const saved: Record<string, string | undefined> = {};
  for (const [k, v] of Object.entries({ ...BASE_ENV, ...env })) {
    saved[k] = process.env[k];
    process.env[k] = v;
  }
  try {
    const mod = await Test.createTestingModule({ imports: [AppModule] }).compile();
    const app = mod.createNestApplication<NestExpressApplication>({ bodyParser: false });
    configureApp(app);
    await app.init();
    return app;
  } finally {
    for (const [k, v] of Object.entries(saved)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
}

const ev = () => ({ event_id: randomUUID(), type: 'limiter.failure', occurred_at: new Date().toISOString(), schema_version: 1, payload: {} });

function client(app: NestExpressApplication) {
  const server = app.getHttpServer();
  const post = async () => {
    const t0 = performance.now();
    const r = await request(server).post('/v1/events').set('Authorization', 'Bearer key_a').send(ev());
    return { status: r.status, ms: performance.now() - t0, reason: r.body?.reason as string | undefined, retryAfter: r.headers['retry-after'] as string | undefined };
  };
  const metrics = async () => (await request(server).get('/metrics')).text;
  const metric = async (re: RegExp) => Number((await metrics()).match(re)?.[1] ?? 0);
  /** Sum over every series of `re` (one capture group: the value). */
  const metricSum = async (re: RegExp) => [...(await metrics()).matchAll(new RegExp(re.source, 'g'))].reduce((a, m) => a + Number(m[1]), 0);
  const readyz = async () => (await request(server).get('/readyz')).status;
  return { post, metric, metricSum, readyz };
}

const pct = (xs: number[], p: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.ceil((p / 100) * xs.length) - 1)];
const FROM_REDIS = /ep_ratelimit_decisions_total\{algorithm="token",decision="allowed",source="redis"\} (\d+)/;
const FROM_LOCAL = /ep_ratelimit_decisions_total\{algorithm="token",decision="(?:allowed)",source="local"\} (\d+)/;

beforeAll(async () => {
  const r = await fetch(`${TOXI}/proxies/redis`);
  if (!r.ok) throw new Error('toxiproxy proxy "redis" missing: run `make toxiproxy`');
});

afterEach(async () => {
  await removeLatency();
  await setRedisProxy(true);
});

describe('limiter failure policy through Toxiproxy (S5-F4)', () => {
  it('[G21.latency] latency 50 ms with a 5 ms budget: requests stay fast, decisions fall back to local; recovery goes back to Redis', async () => {
    const app = await startApp({ REDIS_URL: VIA_PROXY, LIMITER_FAILURE_POLICY: 'local' });
    try {
      const c = client(app);
      expect((await c.post()).status).toBe(202);
      expect(await c.metric(FROM_REDIS)).toBeGreaterThanOrEqual(1);

      // The limit check itself (ep_ingest_limit_check_duration_seconds, every outcome): checks done within 25 ms.
      const CHECKS = /ep_ingest_limit_check_duration_seconds_count\{[^}]*\} (\d+)/;
      const FAST = /ep_ingest_limit_check_duration_seconds_bucket\{[^}]*le="0\.025"[^}]*\} (\d+)/;
      const checks0 = await c.metricSum(CHECKS);
      const fast0 = await c.metricSum(FAST);
      await addLatency(50);
      const slow: number[] = [];
      for (let i = 0; i < 60; i++) {
        const r = await c.post();
        expect([202, 429]).toContain(r.status);
        slow.push(r.ms);
      }
      const timeouts = await c.metric(/ep_ratelimit_fallback_total\{policy="local",reason="timeout"\} (\d+)/);
      const breakerOpen = await c.metric(/ep_ratelimit_fallback_total\{policy="local",reason="breaker_open"\} (\d+)/);
      const fromLocal = await c.metric(FROM_LOCAL);
      expect(timeouts).toBeGreaterThanOrEqual(5);
      expect(breakerOpen).toBeGreaterThan(0);
      expect(fromLocal).toBeGreaterThan(0);
      // Never the Redis latency: every limit check took the timeout (5 ms) or the open breaker (0 ms), so none took
      // more than 25 ms. The end-to-end request time also includes the Kafka produce: its p95 was 16.9 ms at step 6
      // but 50.9 ms on a loaded host at the Stage 5 close-out, so it is recorded, and only its median is bounded.
      const checks = (await c.metricSum(CHECKS)) - checks0;
      expect(checks).toBeGreaterThanOrEqual(slow.length);
      expect((await c.metricSum(FAST)) - fast0).toBe(checks);
      expect(pct(slow, 50)).toBeLessThan(50);

      await removeLatency();
      const redisBefore = await c.metric(FROM_REDIS);
      const t0 = Date.now();
      let back = Infinity;
      while (Date.now() - t0 < 10_000) {
        await c.post();
        if ((await c.metric(FROM_REDIS)) > redisBefore) {
          back = Date.now() - t0;
          break;
        }
        await sleep(20);
      }
      expect(back).toBeLessThan(2_000); // one probe interval (300 ms) plus a request
      expect(await c.metric(/ep_ratelimit_breaker_state\{limiter="ingest"\} (\d+)/)).toBe(0);
      record('latency_50ms_timeout_5ms', { requests: slow.length, p50_ms: pct(slow, 50), p95_ms: pct(slow, 95), max_ms: Math.max(...slow), fallback_timeout: timeouts, fallback_breaker_open: breakerOpen, decisions_local: fromLocal, back_to_redis_ms: back });
    } finally {
      await app.close();
    }
  }, 120_000);

  it('[G21.cut-open] Redis cut, policy open: every request is accepted (no 429 even past the burst), /readyz stays 200', async () => {
    const app = await startApp({ REDIS_URL: VIA_PROXY, LIMITER_FAILURE_POLICY: 'open' });
    try {
      const c = client(app);
      expect((await c.post()).status).toBe(202);
      await setRedisProxy(false);
      const statuses: number[] = [];
      for (let i = 0; i < 250; i++) statuses.push((await c.post()).status); // > burst 200
      expect(statuses.filter((s) => s !== 202)).toEqual([]);
      expect(await c.readyz()).toBe(200);
      record('redis_cut_open', { requests: statuses.length, accepted: statuses.filter((s) => s === 202).length });
    } finally {
      await app.close();
    }
  }, 120_000);

  it('[G21.cut-closed] Redis cut, policy closed: 503 limiter_unavailable + Retry-After (never 429), /readyz 503; recovery: 202 and ready', async () => {
    const app = await startApp({ REDIS_URL: VIA_PROXY, LIMITER_FAILURE_POLICY: 'closed', LIMITER_FAILCLOSED_RETRY_S: '2' });
    try {
      const c = client(app);
      expect((await c.post()).status).toBe(202);
      expect(await c.readyz()).toBe(200);
      await setRedisProxy(false);
      const rs = [];
      for (let i = 0; i < 30; i++) rs.push(await c.post());
      expect(rs.every((r) => r.status === 503 && r.reason === 'limiter_unavailable' && r.retryAfter === '2')).toBe(true);
      expect(pct(rs.map((r) => r.ms), 95)).toBeLessThan(50);
      expect(await c.readyz()).toBe(503);

      await setRedisProxy(true);
      const t0 = Date.now();
      let ok = false;
      while (!ok && Date.now() - t0 < 15_000) {
        ok = (await c.post()).status === 202;
        if (!ok) await sleep(100);
      }
      expect(ok).toBe(true);
      const recoveredMs = Date.now() - t0;
      expect(await c.readyz()).toBe(200);
      record('redis_cut_closed', { requests: rs.length, all_503: true, p95_ms: pct(rs.map((r) => r.ms), 95), recovered_ms: recoveredMs });
    } finally {
      await app.close();
    }
  }, 120_000);

  it('[G21.cut-local] Redis cut, policy local: the node enforces its fraction (burst 200 / 3 = 66, rate 100 / 3), /readyz stays 200', async () => {
    const app = await startApp({ REDIS_URL: VIA_PROXY, LIMITER_FAILURE_POLICY: 'local' });
    try {
      const c = client(app);
      expect((await c.post()).status).toBe(202);
      await setRedisProxy(false);
      const t0 = Date.now();
      // Concurrent, so the offered rate is far above the local share (a sequential client would stay under it).
      const statuses = (await Promise.all(Array.from({ length: 150 }, () => c.post()))).map((r) => r.status);
      const elapsedS = (Date.now() - t0) / 1000;
      const accepted = statuses.filter((s) => s === 202).length;
      expect(statuses.filter((s) => s !== 202 && s !== 429)).toEqual([]);
      expect(accepted).toBeGreaterThanOrEqual(66);
      expect(statuses.filter((s) => s === 429).length).toBeGreaterThan(0); // the local bucket does refuse
      expect(accepted).toBeLessThanOrEqual(66 + Math.ceil(33.333 * elapsedS) + 1);
      expect(await c.readyz()).toBe(200);
      record('redis_cut_local', { requests: statuses.length, accepted, elapsed_s: elapsedS, bound: 66 + Math.ceil(33.333 * elapsedS) + 1 });
    } finally {
      await app.close();
    }
  }, 120_000);
});

describe('Sentinel failover under load (S5-F4)', () => {
  const GROUP = 'ep-main';
  const sentinel = new Redis({ host: 'localhost', port: 26379, lazyConnect: true });
  const primary = async () => ((await sentinel.call('SENTINEL', 'get-master-addr-by-name', GROUP)) as string[])[0];
  async function failover(): Promise<number> {
    const from = await primary();
    const t0 = Date.now();
    for (;;) {
      try {
        await sentinel.call('SENTINEL', 'FAILOVER', GROUP);
        break;
      } catch {
        if (Date.now() - t0 > 60_000) throw new Error('Sentinel refused the failover for 60 s');
        await sleep(500);
      }
    }
    while ((await primary()) === from) {
      if (Date.now() - t0 > 60_000) throw new Error('no new primary after 60 s');
      await sleep(100);
    }
    return Date.now() - t0;
  }

  beforeAll(async () => {
    await sentinel.connect();
    if ((await primary()) !== 'redis') await failover();
  }, 120_000);
  afterAll(async () => {
    try {
      if ((await primary()) !== 'redis') await failover(); // back to the documented topology
    } finally {
      sentinel.disconnect();
    }
  }, 120_000);

  it('[G21.failover] policy local, 20 s at ~60 req/s, failover after 5 s: no request fails; time back to Redis recorded', async () => {
    const app = await startApp({ REDIS_MODE: 'sentinel', REDIS_DB: '15', LIMITER_FAILURE_POLICY: 'local', LIMITER_TIMEOUT_MS: '20' });
    try {
      const c = client(app);
      expect((await c.post()).status).toBe(202);
      const statuses: number[] = [];
      let failoverAt = 0;
      let failoverMs = 0;
      let lastFallbackAt = 0;
      let lastFallbacks = 0;
      const sumFallbacks = async () => {
        const text = (await request(app.getHttpServer()).get('/metrics')).text;
        return [...text.matchAll(/ep_ratelimit_fallback_total\{policy="local",reason="[a-z_]+"\} (\d+)/g)].reduce((a, m) => a + Number(m[1]), 0);
      };
      const t0 = Date.now();
      const load = (async () => {
        while (Date.now() - t0 < 20_000) {
          const tick = Date.now();
          const batch = await Promise.all(Array.from({ length: 6 }, () => c.post()));
          statuses.push(...batch.map((r) => r.status));
          const f = await sumFallbacks();
          if (f !== lastFallbacks) {
            lastFallbacks = f;
            lastFallbackAt = Date.now();
          }
          await sleep(Math.max(0, 100 - (Date.now() - tick)));
        }
      })();
      await sleep(5_000);
      failoverAt = Date.now();
      failoverMs = await failover();
      await load;
      const failed = statuses.filter((s) => s !== 202 && s !== 429);
      const failovers = await c.metric(/ep_ratelimit_failovers_total\{limiter="ingest"\} (\d+)/);
      const toNormalMs = lastFallbackAt > failoverAt ? lastFallbackAt - failoverAt : 0;
      record('sentinel_failover_local', { requests: statuses.length, failed: failed.length, accepted: statuses.filter((s) => s === 202).length, denied_429: statuses.filter((s) => s === 429).length, failover_ms: failoverMs, fallbacks: lastFallbacks, time_to_normal_ms: toNormalMs, failovers_seen: failovers });
      expect(failed).toEqual([]);
      expect(failovers).toBeGreaterThanOrEqual(1);
      // Back on Redis: the last fallback is well before the end of the run.
      expect(Date.now() - lastFallbackAt).toBeGreaterThan(1_000);
    } finally {
      await app.close();
    }
  }, 180_000);
});
