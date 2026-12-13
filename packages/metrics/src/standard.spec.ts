import { createServer, request } from 'node:http';
import type { AddressInfo } from 'node:net';
import { Registry } from '@prometheus-io/client';
import { HTTP_BUCKETS, expressAppRoute, expressRoute, routeMatcher, standardMetrics, tenantLabelsEnabled } from './standard.js';

const get = (port: number, path: string) =>
  new Promise<number>((resolve, reject) => {
    request({ host: '127.0.0.1', port, path }, (res) => {
      res.resume();
      res.on('end', () => resolve(res.statusCode!));
    })
      .on('error', reject)
      .end();
  });

describe('route templates', () => {
  it('a request to /v1/events/abc counts under /v1/events/:id; unknown paths are "other"', () => {
    const m = routeMatcher(['/v1/events', '/v1/events/:id', '/v1/admin/tenants/:tenant/rules/:rule', '/debug/stats']);
    expect(m('/v1/events')).toBe('/v1/events');
    expect(m('/v1/events/')).toBe('/v1/events');
    expect(m('/v1/events/abc')).toBe('/v1/events/:id');
    expect(m('/v1/events/abc/def')).toBe('other');
    expect(m('/v1/admin/tenants/t1/rules/r9')).toBe('/v1/admin/tenants/:tenant/rules/:rule');
    expect(m('/debug/stats')).toBe('/debug/stats');
    expect(m('/wp-admin.php')).toBe('other');
  });

  it('Express app: a request answered before routing (auth, limits) still gets its template from the app routes', () => {
    const app = { router: { stack: [{ route: { path: '/v1/events' } }, { name: 'query' }, { route: { path: '/v1/events/:id' } }] } };
    const r = expressAppRoute(app);
    expect(r({ url: '/v1/events?x=1' } as any)).toBe('/v1/events'); // no req.route: a 401 from the auth middleware
    expect(r({ url: '/v1/events/e1' } as any)).toBe('/v1/events/:id');
    expect(r({ url: '/v1/events', route: { path: '/v1/events' } } as any)).toBe('/v1/events');
    expect(r({ url: '/nope' } as any)).toBe('other');
  });

  it('Express: the matched route wins over the matcher', () => {
    const r = expressRoute(() => 'other');
    expect(r({ url: '/x/1', route: { path: '/x/:id' }, baseUrl: '/v1' } as any)).toBe('/v1/x/:id');
    expect(r({ url: '/nope' } as any)).toBe('other');
  });
});

describe('standard metrics', () => {
  it('ep_build_info, RED by template with a 0.05 s bucket; health and metrics routes not counted', async () => {
    const registry = new Registry();
    const { http, identity } = standardMetrics(registry, 'svc', { SERVICE_VERSION: 'sha-abc', SERVICE_REVISION: 'abc' });
    expect(identity).toEqual({ service: 'svc', version: 'sha-abc', revision: 'abc' });
    expect(HTTP_BUCKETS).toContain(0.05);
    const server = http.instrument(
      createServer((req, res) => {
        res.statusCode = req.url?.startsWith('/v1/events/') ? 404 : 200;
        res.end();
      }),
      (req) => routeMatcher(['/v1/events', '/v1/events/:id'])((req.url ?? '/').split('?')[0]),
    );
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as AddressInfo).port;
    await get(port, '/v1/events/abc');
    await get(port, '/v1/events/def?x=1');
    await get(port, '/healthz');
    await get(port, '/readyz');
    await get(port, '/metrics');
    server.close();
    const text = await registry.metrics();
    expect(text).toContain('ep_build_info{service="svc",version="sha-abc",revision="abc"} 1');
    expect(text).toContain('http_server_requests_total{service="svc",route="/v1/events/:id",method="GET",code="404"} 2');
    expect(text).toMatch(/http_server_request_duration_seconds_bucket\{le="0.05",service="svc",route="\/v1\/events\/:id",method="GET"\} 2/);
    expect(text).not.toMatch(/route="\/(healthz|readyz|metrics)"/);
    expect(text).not.toContain('/v1/events/abc');
    expect(text).toContain('http_server_requests_in_flight{service="svc"} 0');
  });

  it('SERVICE_NAME overrides the default service name', () => {
    const { identity } = standardMetrics(new Registry(), 'svc', { SERVICE_NAME: 'svc-canary' });
    expect(identity.service).toBe('svc-canary');
  });

  it('METRICS_TENANT_LABELS: on by default (local), off folds; a bad value is an error', () => {
    expect(tenantLabelsEnabled({})).toBe(true);
    expect(tenantLabelsEnabled({ METRICS_TENANT_LABELS: 'off' })).toBe(false);
    expect(() => tenantLabelsEnabled({ METRICS_TENANT_LABELS: 'maybe' })).toThrow(/METRICS_TENANT_LABELS/);
  });
});
