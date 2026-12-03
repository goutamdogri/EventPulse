import express from 'express';
import nodeHttp from 'node:http';
import request from 'supertest';
import { Registry } from '@prometheus-io/client';
import { MemoryLimiter } from '@eventpulse/ratelimit';
import { StaticKeyResolver } from '@eventpulse/tenant-auth';
import { NodeGuard, TenantBulkhead } from './bulkhead.js';
import { LimitMetrics, TenantLabels } from './limit-metrics.js';
import { limitsMiddleware } from './limits.middleware.js';
import type { LimitsDeps } from './limits.middleware.js';
import { TenantQueueShare } from './queue-share.js';

describe('TenantBulkhead / NodeGuard (S5-F10)', () => {
  it('per tenant: acquire up to max, release frees a slot, the map only holds tenants in flight', () => {
    const b = new TenantBulkhead();
    expect(b.tryAcquire('a', 2)).toBe(true);
    expect(b.tryAcquire('a', 2)).toBe(true);
    expect(b.tryAcquire('a', 2)).toBe(false);
    expect(b.tryAcquire('b', 2)).toBe(true); // other tenants unaffected
    b.release('a');
    expect(b.tryAcquire('a', 2)).toBe(true);
    b.release('a');
    b.release('a');
    b.release('b');
    expect(b.tenants).toBe(0);
    b.release('a'); // extra releases never go negative
    expect(b.of('a')).toBe(0);
  });

  it('node guard: max 0 is off', () => {
    const off = new NodeGuard(0);
    for (let i = 0; i < 10_000; i++) expect(off.tryAcquire()).toBe(true);
    const g = new NodeGuard(1);
    expect(g.tryAcquire()).toBe(true);
    expect(g.tryAcquire()).toBe(false);
    g.release();
    g.release();
    expect(g.inflight).toBe(0);
  });
});

/** An app whose handler waits until `gate` is opened (a slow Kafka), to hold requests in flight. */
function app(over: Partial<LimitsDeps> = {}) {
  let open: () => void = () => undefined;
  let gate = new Promise<void>((r) => (open = r));
  const registry = new Registry();
  const metrics = new LimitMetrics(registry);
  const bulkhead = new TenantBulkhead();
  const nodeGuard = new NodeGuard(0);
  const deps: LimitsDeps = {
    resolver: new StaticKeyResolver(new Map([['k1', 't1'], ['k2', 't2']])),
    limitsOf: async () => ({ rate_per_s: 1_000, burst: 1_000, max_payload_bytes: 4_096, max_inflight: 2 }),
    unknownTenant: 'reject',
    limiter: new MemoryLimiter('token'),
    enabled: true,
    bodyLimitBytes: 4_096,
    metrics,
    bulkhead,
    ...over,
  };
  const a = express();
  a.use(limitsMiddleware(deps));
  a.use(express.json());
  a.post('/v1/events', async (req, res, next) => {
    if ((req.body as any)?.fail) return next(new Error('boom'));
    await gate;
    res.status(202).json({ ok: true });
  });
  a.use((err: any, _req: any, res: any, _next: any) => res.status(500).json({ error: err.message }));
  return {
    a,
    registry,
    bulkhead,
    nodeGuard,
    release: () => {
      open();
      gate = new Promise<void>((r) => (open = r));
    },
  };
}

const send = (port: number, key: string, body: object = {}) =>
  new Promise<number>((resolve, reject) => {
    const q = nodeHttp.request({ port, method: 'POST', path: '/v1/events', headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' } }, (res) => {
      res.resume();
      res.on('end', () => resolve(res.statusCode!));
    });
    q.on('error', reject);
    q.end(JSON.stringify(body));
  });

const until = async (ok: () => boolean) => {
  for (let i = 0; i < 200 && !ok(); i++) await new Promise((r) => setTimeout(r, 5));
  expect(ok()).toBe(true);
};

describe('bulkhead in the limits middleware (S5-F10)', () => {
  it('over max_inflight: 429 reason=inflight + Retry-After 1; other tenants unaffected; slots come back on finish', async () => {
    const ctx = app();
    const server = ctx.a.listen(0);
    const port = (server.address() as any).port;
    try {
      const held = [send(port, 'k1'), send(port, 'k1')];
      await until(() => ctx.bulkhead.of('t1') === 2);
      const r = await request(server).post('/v1/events').set('authorization', 'Bearer k1').send({});
      expect(r.status).toBe(429);
      expect(r.headers['retry-after']).toBe('1');
      expect(r.body).toMatchObject({ error: 'too_many_inflight', reason: 'inflight', max_inflight: 2 });
      const other = send(port, 'k2'); // t2 has its own slots
      await until(() => ctx.bulkhead.of('t2') === 1);
      ctx.release();
      expect(await Promise.all([...held, other])).toEqual([202, 202, 202]);
      await until(() => ctx.bulkhead.tenants === 0);
      expect(await ctx.registry.metrics()).toMatch(/ep_ratelimit_denied_total\{tenant="t1",reason="inflight"\} 1/);
    } finally {
      server.close();
    }
  });

  it('released on error (500) and on client abort', async () => {
    const ctx = app();
    const server = ctx.a.listen(0);
    const port = (server.address() as any).port;
    try {
      expect(await send(port, 'k1', { fail: true })).toBe(500);
      await until(() => ctx.bulkhead.tenants === 0);
      // abort: the client goes away while the handler waits
      const q = nodeHttp.request({ port, method: 'POST', path: '/v1/events', headers: { authorization: 'Bearer k1', 'content-type': 'application/json' } });
      q.on('error', () => undefined);
      q.end('{}');
      await until(() => ctx.bulkhead.of('t1') === 1);
      q.destroy();
      await until(() => ctx.bulkhead.of('t1') === 0);
      ctx.release();
    } finally {
      server.close();
    }
  });

  it('node guard: over INGEST_MAX_INFLIGHT -> 503 node_overloaded before authentication', async () => {
    const guard = new NodeGuard(1);
    const ctx = app({ nodeGuard: guard, retryAfterS: 2 });
    const server = ctx.a.listen(0);
    const port = (server.address() as any).port;
    try {
      const held = send(port, 'k1');
      await until(() => guard.inflight === 1);
      const r = await request(server).post('/v1/events').send({}); // no key at all: still 503, not 401
      expect(r.status).toBe(503);
      expect(r.headers['retry-after']).toBe('2');
      expect(r.body).toMatchObject({ reason: 'node_overloaded' });
      ctx.release();
      expect(await held).toBe(202);
      await until(() => guard.inflight === 0);
      expect(await ctx.registry.metrics()).toMatch(/ep_ingest_node_shed_total 1/);
    } finally {
      server.close();
    }
  });

  it('per-tenant latency: ep_http_request_duration_seconds{route,tenant,status_class}', async () => {
    const ctx = app({ bulkhead: undefined });
    ctx.release();
    const server = ctx.a.listen(0);
    try {
      const go = request(server).post('/v1/events').set('authorization', 'Bearer k1').send({});
      setTimeout(() => ctx.release(), 5);
      expect((await go).status).toBe(202);
      await request(server).post('/v1/events').send({}); // 401: no tenant
      const text = await ctx.registry.metrics();
      expect(text).toMatch(/ep_http_request_duration_seconds_count\{route="\/v1\/events",tenant="t1",status_class="2xx"\} 1/);
      expect(text).toMatch(/ep_http_request_duration_seconds_count\{route="\/v1\/events",tenant="none",status_class="4xx"\} 1/);
    } finally {
      server.close();
    }
  });
});

describe('TenantQueueShare (S5-F10)', () => {
  it('counts per tenant, folds labels, reports the top share', async () => {
    const registry = new Registry();
    const q = new TenantQueueShare(registry, new TenantLabels(1));
    for (let i = 0; i < 3; i++) q.add('a');
    q.add('b');
    q.add('c');
    expect(q.topShare()).toBeCloseTo(0.6);
    const text = await registry.metrics();
    expect(text).toMatch(/ep_ingest_queue_tenant_messages\{tenant="a"\} 3/);
    expect(text).toMatch(/ep_ingest_queue_tenant_messages\{tenant="__other__"\} 2/);
    for (const t of ['a', 'a', 'a', 'b', 'c']) q.done(t);
    expect(q.topShare()).toBe(0);
    expect(await registry.metrics()).not.toMatch(/ep_ingest_queue_tenant_messages\{/);
  });
});
