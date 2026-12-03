import nodeHttp from 'node:http';
import express from 'express';
import request from 'supertest';
import { Registry } from '@prometheus-io/client';
import { LimiterUnavailableError, MemoryLimiter, ResilientLimiter, resilientConfigFromEnv } from '@eventpulse/ratelimit';
import type { RateLimiter } from '@eventpulse/ratelimit';
import { StaticKeyResolver } from '@eventpulse/tenant-auth';
import { parseBytes, perRequestJson } from './body-limit.js';
import { LimitMetrics, OTHER_TENANT, TenantLabels } from './limit-metrics.js';
import { DenyLog, rateLimitPolicy } from './deny-response.js';
import { limitsMiddleware, retryAfterSeconds } from './limits.middleware.js';
import type { LimitsDeps, TenantLimits } from './limits.middleware.js';

const LIMITS: Record<string, TenantLimits> = {
  t1: { rate_per_s: 10, burst: 3, max_payload_bytes: 300 },
  t2: { rate_per_s: 10, burst: 100, max_payload_bytes: 2_000 },
};

function app(over: Partial<LimitsDeps> = {}, clock = { t: 1_000_000 }, tenantLabelMax = 500) {
  const parsed: string[] = [];
  const handled: string[] = [];
  const registry = new Registry();
  const deps: LimitsDeps = {
    resolver: new StaticKeyResolver(new Map([['k1', 't1'], ['k2', 't2'], ['k9', 'ghost']])),
    limitsOf: async (t) => LIMITS[t] ?? null,
    unknownTenant: 'reject',
    limiter: new MemoryLimiter('token', { clock: { now: () => clock.t } }),
    enabled: true,
    bodyLimitBytes: 1_024,
    metrics: new LimitMetrics(registry, tenantLabelMax),
    ...over,
  };
  const a = express();
  a.use(limitsMiddleware(deps));
  const json = perRequestJson(deps.bodyLimitBytes, (req) => deps.metrics!.payload(req.tenantId ?? 'unknown', 'stream'));
  a.use((req, res, next) => {
    parsed.push(req.path); // the body parser's spy: what reached it
    return json(req, res, next);
  });
  a.post('/v1/events', (req, res) => {
    handled.push((req as any).tenantId);
    res.status(202).json({ ok: true });
  });
  a.post('/v1/other', (_req, res) => res.status(200).json({ other: true }));
  // Like the app's exceptions filter: LimiterUnavailableError -> 503 (named, not instanceof: the error handler is generic).
  a.use((err: any, _req: any, res: any, _next: any) => res.status(err.status ?? (err.name === 'LimiterUnavailableError' ? 503 : 500)).json({ error: err.type ?? err.name ?? err.message }));
  return { a, parsed, handled, registry, clock };
}

const post = (a: express.Express, key: string | null, body: unknown = { x: 1 }) => {
  const r = request(a).post('/v1/events').set('content-type', 'application/json');
  if (key) r.set('authorization', `Bearer ${key}`);
  return r.send(JSON.stringify(body));
};

describe('limits middleware (S5-F1)', () => {
  it('burst then 429 with Retry-After; a denied request never reaches the body parser', async () => {
    const { a, parsed, handled } = app();
    for (let i = 0; i < 3; i++) expect((await post(a, 'k1')).status).toBe(202);
    const r = await post(a, 'k1');
    expect(r.status).toBe(429);
    expect(r.headers['retry-after']).toBe('1'); // 100 ms -> 1 s (min 1)
    expect(r.body).toMatchObject({ error: 'rate_limited', retry_after_ms: 100 });
    expect(parsed).toHaveLength(3);
    expect(handled).toEqual(['t1', 't1', 't1']);
  });

  it('refills: the clock moves, requests pass again', async () => {
    const ctx = app();
    for (let i = 0; i < 3; i++) await post(ctx.a, 'k1');
    expect((await post(ctx.a, 'k1')).status).toBe(429);
    ctx.clock.t += 100;
    expect((await post(ctx.a, 'k1')).status).toBe(202);
  });

  it('413 by Content-Length before anything is read, and 413 while streaming a chunked body', async () => {
    const { a, parsed, registry } = app();
    const big = { pad: 'x'.repeat(400) };
    const r = await post(a, 'k1', big);
    expect(r.status).toBe(413);
    expect(r.body).toMatchObject({ error: 'payload_too_large', max_payload_bytes: 300 });
    expect(parsed).toHaveLength(0);
    // chunked: no Content-Length, the parser gets the tenant's 300 bytes as its limit
    const chunked = await new Promise<number>((resolve, reject) => {
      const server = a.listen(0, () => {
        const port = (server.address() as any).port;
        const http = nodeHttp;
        const q = http.request({ port, method: 'POST', path: '/v1/events', headers: { authorization: 'Bearer k1', 'content-type': 'application/json', 'transfer-encoding': 'chunked' } }, (res: any) => {
          res.resume();
          res.on('end', () => server.close(() => resolve(res.statusCode)));
        });
        q.on('error', reject);
        q.write(JSON.stringify(big).slice(0, 200));
        q.end(JSON.stringify(big).slice(200));
      });
    });
    expect(chunked).toBe(413);
    expect(await registry.metrics()).toMatch(/ep_ingest_payload_rejected_total\{tenant="t1",by="stream"\} 1/);
  });

  it('a tenant limit above BODY_LIMIT is capped by BODY_LIMIT', async () => {
    const { a } = app({ bodyLimitBytes: 1_024 });
    expect((await post(a, 'k2', { pad: 'x'.repeat(1_500) })).status).toBe(413); // t2 allows 2000, BODY_LIMIT 1024
  });

  it('401 without a key, with an unknown key, and for a key whose tenant is unknown (postgres mode)', async () => {
    const { a, parsed } = app();
    expect((await post(a, null)).status).toBe(401);
    expect((await post(a, 'nope')).status).toBe(401);
    expect((await post(a, 'k9')).status).toBe(401);
    expect(parsed).toHaveLength(0);
  });

  it('env keys: an unknown tenant gets the defaults; no tenant store at all: the defaults', async () => {
    expect((await post(app({ unknownTenant: 'defaults' }).a, 'k9')).status).toBe(202);
    expect((await post(app({ limitsOf: undefined }).a, 'k9')).status).toBe(202);
  });

  it('RATE_LIMIT_ENABLED=false: no bucket, the payload cap still applies', async () => {
    const { a } = app({ enabled: false });
    for (let i = 0; i < 10; i++) expect((await post(a, 'k1')).status).toBe(202);
    expect((await post(a, 'k1', { pad: 'x'.repeat(400) })).status).toBe(413);
  });

  it('the limiter failing lets the request through (fail open until step 6) and is counted', async () => {
    const broken: RateLimiter = { algorithm: 'token', consume: async () => Promise.reject(new Error('redis down')), close: async () => undefined };
    const seen: unknown[] = [];
    const { a, registry } = app({ limiter: broken, onLimiterError: (e) => seen.push(e) });
    expect((await post(a, 'k1')).status).toBe(202);
    expect(seen).toHaveLength(1);
    expect(await registry.metrics()).toMatch(/ep_ingest_limiter_errors_total 1/);
  });

  it('the tenant store failing goes to the error handler (503 in the app)', async () => {
    const { a } = app({ limitsOf: async () => Promise.reject(Object.assign(new Error('pg down'), { status: 503 })) });
    expect((await post(a, 'k1')).status).toBe(503);
  });

  it('only POST /v1/events is checked', async () => {
    const { a } = app();
    expect((await request(a).post('/v1/other').send({})).status).toBe(200);
  });

  it('metrics: check duration by outcome, payload rejections by tenant', async () => {
    const { a, registry } = app();
    await post(a, 'k1');
    await post(a, 'k1', { pad: 'x'.repeat(400) });
    const text = await registry.metrics();
    expect(text).toMatch(/ep_ingest_limit_check_duration_seconds_count\{outcome="allowed"\} 1/);
    expect(text).toMatch(/ep_ingest_limit_check_duration_seconds_count\{outcome="payload_too_large"\} 1/);
    expect(text).toMatch(/ep_ingest_payload_rejected_total\{tenant="t1",by="header"\} 1/);
  });
});

describe('helpers', () => {
  it('Retry-After seconds: ceil, at least 1', () => {
    expect(retryAfterSeconds(1)).toBe(1);
    expect(retryAfterSeconds(1_000)).toBe(1);
    expect(retryAfterSeconds(1_500)).toBe(2);
    expect(retryAfterSeconds(0)).toBe(1);
  });

  it('BODY_LIMIT parsing', () => {
    expect(parseBytes('64kb')).toBe(65_536);
    expect(parseBytes('1mb')).toBe(1_048_576);
    expect(parseBytes('500')).toBe(500);
    expect(() => parseBytes('lots')).toThrow();
  });
});

describe('429 contract and per-tenant counting (S5-F3)', () => {
  it('429: Retry-After + RateLimit-* headers and the body with the tenant limits; allowed: RateLimit-Remaining', async () => {
    const { a } = app();
    const remaining: string[] = [];
    for (let i = 0; i < 3; i++) remaining.push((await post(a, 'k1')).headers['ratelimit-remaining']);
    expect(remaining).toEqual(['2', '1', '0']);
    const r = await post(a, 'k1');
    expect(r.status).toBe(429);
    expect(r.headers['content-type']).toMatch(/^application\/json/);
    expect(r.headers).toMatchObject({
      'retry-after': '1',
      'ratelimit-limit': '3',
      'ratelimit-remaining': '0',
      'ratelimit-reset': '1', // 300 ms to a full bucket -> 1 s
      'ratelimit-policy': '3;w=1',
    });
    expect(r.body).toEqual({ statusCode: 429, error: 'rate_limited', message: 'tenant t1 is over its rate limit', limit: { rate_per_s: 10, burst: 3 }, retry_after_ms: 100 });
  });

  it('header math: Retry-After ceil and min 1; policy window = ceil(burst / rate), min 1', () => {
    expect([1, 999, 1000, 1001, 1500].map(retryAfterSeconds)).toEqual([1, 1, 1, 2, 2]);
    expect(rateLimitPolicy({ rate_per_s: 100, burst: 200 })).toBe('200;w=2');
    expect(rateLimitPolicy({ rate_per_s: 10, burst: 25 })).toBe('25;w=3');
    expect(rateLimitPolicy({ rate_per_s: 1_000, burst: 10 })).toBe('10;w=1');
  });

  it('counters by tenant and decision / reason; usage records allowed, denied and payload', async () => {
    const usage: string[] = [];
    const { a, registry } = app({ usage: { record: (t, f) => usage.push(`${t}:${f}`) } });
    for (let i = 0; i < 4; i++) await post(a, 'k1'); // 3 allowed, 1 rate
    await post(a, 'k2', { pad: 'x'.repeat(1_500) }); // 413 (BODY_LIMIT 1024)
    await post(a, null); // 401: not a tenant, not counted
    const text = await registry.metrics();
    expect(text).toMatch(/ep_ratelimit_requests_total\{tenant="t1",decision="allowed"\} 3/);
    expect(text).toMatch(/ep_ratelimit_requests_total\{tenant="t1",decision="denied"\} 1/);
    expect(text).toMatch(/ep_ratelimit_denied_total\{tenant="t1",reason="rate"\} 1/);
    expect(text).toMatch(/ep_ratelimit_requests_total\{tenant="t2",decision="denied"\} 1/);
    expect(text).toMatch(/ep_ratelimit_denied_total\{tenant="t2",reason="payload"\} 1/);
    expect(usage).toEqual(['t1:allowed', 't1:allowed', 't1:allowed', 't1:denied', 't2:payload']);
  });

  it('a 413 found while streaming is counted like the one by header', async () => {
    const { a, registry } = app();
    const status = await new Promise<number>((resolve, reject) => {
      const server = a.listen(0, () => {
        const q = nodeHttp.request({ port: (server.address() as any).port, method: 'POST', path: '/v1/events', headers: { authorization: 'Bearer k1', 'content-type': 'application/json', 'transfer-encoding': 'chunked' } }, (res) => {
          res.resume();
          res.on('end', () => server.close(() => resolve(res.statusCode!)));
        });
        q.on('error', reject);
        q.end(JSON.stringify({ pad: 'x'.repeat(400) }));
      });
    });
    expect(status).toBe(413);
    expect(await registry.metrics()).toMatch(/ep_ratelimit_denied_total\{tenant="t1",reason="payload"\} 1/);
  });

  it('tenant labels fold into __other__ past TENANT_LABEL_MAX', async () => {
    const labels = new TenantLabels(2);
    expect(['a', 'b', 'c', 'a', 'd'].map((t) => labels.label(t))).toEqual(['a', 'b', OTHER_TENANT, 'a', OTHER_TENANT]);
    const { a, registry } = app({}, undefined, 1);
    await post(a, 'k1');
    await post(a, 'k2');
    const text = await registry.metrics();
    expect(text).toMatch(/ep_ratelimit_requests_total\{tenant="t1",decision="allowed"\} 1/);
    expect(text).toMatch(/ep_ratelimit_requests_total\{tenant="__other__",decision="allowed"\} 1/);
    expect(text).not.toContain('tenant="t2"');
  });

  it('deny log: 1 in DENY_LOG_SAMPLE, at most one line per tenant per second, 0 = never', () => {
    const lines: string[] = [];
    let now = 0;
    const log = new DenyLog(10, (l) => lines.push(l), () => now);
    for (let i = 0; i < 25; i++) log.denied('t', 'rate'); // denials 1, 11, 21 are sampled; same second -> 1 line
    expect(lines).toHaveLength(1);
    now = 1_000;
    for (let i = 0; i < 10; i++) log.denied('t', 'rate'); // 31 sampled, a second later
    expect(lines).toHaveLength(2);
    log.denied('u', 'payload'); // another tenant: its own budget
    expect(lines).toHaveLength(3);
    const never: string[] = [];
    const off = new DenyLog(0, (l) => never.push(l));
    for (let i = 0; i < 5; i++) off.denied('t', 'rate');
    expect(never).toEqual([]);
  });
});

describe('failure policy at ingest (S5-F4)', () => {
  const down: RateLimiter = { algorithm: 'token', consume: async () => Promise.reject(new Error('Command timed out')), close: async () => undefined };

  it('closed: the request goes to the error handler as LimiterUnavailableError (503 there), never 429, body never read', async () => {
    const lim = new ResilientLimiter(down, { ...resilientConfigFromEnv({}, 'closed'), name: 'ingest' });
    const { a, parsed } = app({ limiter: lim });
    const r = await post(a, 'k1');
    expect(r.status).toBe(503);
    expect(r.body.error).toBe(new LimiterUnavailableError('conn', 1).name);
    expect(parsed).toHaveLength(0);
  });

  it('open: accepted without a RateLimit-Remaining header (unknown); local: the fraction, with the header', async () => {
    const open = app({ limiter: new ResilientLimiter(down, { ...resilientConfigFromEnv({}, 'open'), name: 'ingest' }) });
    const r = await post(open.a, 'k1');
    expect(r.status).toBe(202);
    expect(r.headers['ratelimit-remaining']).toBeUndefined();
    const local = app({ limiter: new ResilientLimiter(down, { ...resilientConfigFromEnv({}, 'local'), name: 'ingest', localFraction: 1 / 3 }) });
    const statuses: number[] = [];
    for (let i = 0; i < 3; i++) statuses.push((await post(local.a, 'k2')).status); // t2 burst 100 -> 33 locally
    expect(statuses).toEqual([202, 202, 202]);
    expect((await post(local.a, 'k2')).headers['ratelimit-remaining']).toBe('29');
  });
});

