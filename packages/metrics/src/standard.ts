// The standard metrics of every service (Stage 7 step 2a, S7-F8).
//
//   ep_build_info{service,version,revision} 1          dashboards and deploy annotations join on it
//   http_server_requests_total{service,route,method,code}
//   http_server_request_duration_seconds{service,route,method}    buckets include 0.05: the latency SLO is "< 50 ms"
//   http_server_requests_in_flight{service}
//
// `route` is the route TEMPLATE (/v1/events/:id), never the raw path (one series per event id would be unbounded);
// a path no template matches is "other". /healthz, /readyz and /metrics are not counted: probe and scrape traffic
// would distort RED.
// `service` and `version` come from SERVICE_NAME / SERVICE_VERSION (the image sets SERVICE_VERSION); in Kubernetes the
// namespace and pod labels come from the ServiceMonitor, not from the app.
import type { IncomingMessage, Server, ServerResponse } from 'node:http';
import { Counter, Gauge, Histogram, Registry as PromRegistry } from '@prometheus-io/client';
import { trace } from '@opentelemetry/api';
import type { Registry } from '@prometheus-io/client';

export const HTTP_BUCKETS = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5];
export const UNCOUNTED_PATHS = new Set(['/healthz', '/readyz', '/metrics']);

export interface BuildInfo {
  service: string;
  version?: string;
  revision?: string;
}

export function serviceIdentity(defaultService: string, env: Record<string, string | undefined> = process.env): Required<BuildInfo> {
  return { service: env.SERVICE_NAME || defaultService, version: env.SERVICE_VERSION || 'dev', revision: env.SERVICE_REVISION || 'unknown' };
}

/** ep_build_info{service,version,revision} = 1 */
export function registerBuildInfo(registry: Registry, info: Required<BuildInfo>): void {
  const g = new Gauge({ name: 'ep_build_info', help: 'Build of this process (value 1); join on it for versions and deploy annotations.', labelNames: ['service', 'version', 'revision'], registers: [registry] });
  g.labels(info.service, info.version, info.revision).set(1);
}

/** Route templates -> a matcher: "/v1/events/:id" matches /v1/events/abc. First match wins; none: "other". */
export function routeMatcher(templates: string[]): (path: string) => string {
  const esc = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const compiled = templates.map((t) => ({
    t,
    // one regex per template, segment by segment: ":name" matches one non-empty segment
    re: new RegExp(`^${t.split('/').map((seg) => (seg.startsWith(':') ? '[^/]+' : esc(seg))).join('/')}/?$`),
  }));
  return (path: string) => compiled.find((c) => c.re.test(path))?.t ?? 'other';
}

/** One finished request (the slow-request log of packages/logger uses it). */
export interface FinishedRequest {
  route: string;
  method: string;
  code: number;
  ms: number;
}

export class HttpMetrics {
  readonly requests: Counter<'service' | 'route' | 'method' | 'code'>;
  readonly duration: Histogram<'service' | 'route' | 'method'>;
  readonly inFlight: Gauge<'service'>;
  private readonly exemplars: boolean;

  constructor(
    registry: Registry,
    readonly service: string,
  ) {
    const registers = [registry];
    this.requests = new Counter({ name: 'http_server_requests_total', help: 'HTTP requests by route template, method and status code (health and metrics routes excluded).', labelNames: ['service', 'route', 'method', 'code'], registers });
    // Exemplars (trace_id of a sampled request) need an OpenMetrics registry: every service's is (newRegistry())
    this.exemplars = registry.contentType === PromRegistry.OPENMETRICS_CONTENT_TYPE;
    this.duration = new Histogram({ name: 'http_server_request_duration_seconds', help: 'HTTP request duration by route template and method (health and metrics routes excluded). Exemplars: trace_id of sampled requests.', labelNames: ['service', 'route', 'method'], buckets: HTTP_BUCKETS, registers, enableExemplars: this.exemplars });
    this.inFlight = new Gauge({ name: 'http_server_requests_in_flight', help: 'HTTP requests being served (health and metrics routes excluded).', labelNames: ['service'], registers });
    this.requests.labels(service, 'other', 'GET', '200').inc(0); // the series exist from the first scrape
    this.inFlight.labels(service).set(0);
  }

  /**
   * Measure every request of a node:http server. `route(req)` is read when the response finishes (Express sets
   * req.route during routing, so a resolver can use it); default: the templates' matcher on the path.
   */
  instrument(server: Server, route: (req: IncomingMessage) => string, o: { onFinish?: (r: FinishedRequest) => void } = {}): Server {
    server.prependListener('request', (req: IncomingMessage, res: ServerResponse) => {
      const path = (req.url ?? '/').split('?')[0];
      if (UNCOUNTED_PATHS.has(path)) return;
      const start = process.hrtime.bigint();
      // the server span of the HTTP instrumentation (packages/telemetry) is active here: named by route at the end
      const span = trace.getActiveSpan();
      this.inFlight.labels(this.service).inc();
      let done = false;
      const end = () => {
        if (done) return;
        done = true;
        this.inFlight.labels(this.service).dec();
        const r = route(req);
        const method = req.method ?? 'GET';
        const secondsTaken = Number(process.hrtime.bigint() - start) / 1e9;
        this.requests.labels(this.service, r, method, String(res.statusCode)).inc();
        const sc = span?.spanContext();
        const sampled = !!sc && (sc.traceFlags & 1) === 1;
        if (span && r !== 'other') {
          span.updateName(`${method} ${r}`);
          span.setAttribute('http.route', r);
        }
        if (this.exemplars && sampled) this.duration.observe({ labels: { service: this.service, route: r, method }, value: secondsTaken, exemplarLabels: { trace_id: sc!.traceId } as never });
        else this.duration.labels(this.service, r, method).observe(secondsTaken);
        o.onFinish?.({ route: r, method, code: res.statusCode, ms: secondsTaken * 1000 });
      };
      res.once('finish', end);
      res.once('close', end);
    });
    return server;
  }
}

/** Express: the matched route template (baseUrl + route.path) when routing matched, else the templates' matcher. */
export function expressRoute(fallback: (path: string) => string) {
  return (req: IncomingMessage): string => {
    const r = req as IncomingMessage & { route?: { path?: string }; baseUrl?: string; path?: string };
    if (r.route?.path && typeof r.route.path === 'string') return `${r.baseUrl ?? ''}${r.route.path}`;
    return fallback((req.url ?? '/').split('?')[0]);
  };
}

/**
 * The route templates an Express app registered (Nest registers its controllers there), read lazily on the first
 * request (routing is set up by then): the fallback for requests answered before routing (auth, limits, 413).
 */
export function expressRouteTemplates(expressApp: unknown): () => string[] {
  let cached: string[] | undefined;
  return () => {
    if (cached) return cached;
    const a = expressApp as { router?: { stack?: unknown[] }; _router?: { stack?: unknown[] } };
    const stack = (a.router?.stack ?? a._router?.stack ?? []) as Array<{ route?: { path?: unknown } }>;
    const paths = stack.map((l) => l.route?.path).filter((p): p is string => typeof p === 'string');
    if (paths.length) cached = [...new Set(paths)];
    return paths;
  };
}

/** Express route of a request: the matched route, else the app's templates matched on the path. */
export function expressAppRoute(expressApp: unknown): (req: IncomingMessage) => string {
  const templates = expressRouteTemplates(expressApp);
  let matcher: ((path: string) => string) | undefined;
  let size = -1;
  return expressRoute((path) => {
    const t = templates();
    if (!matcher || t.length !== size) {
      matcher = routeMatcher(t);
      size = t.length;
    }
    return matcher(path);
  });
}

/** Every service's registry: OpenMetrics, so histograms can carry exemplars (counter samples keep their _total names). */
export function newRegistry(): PromRegistry {
  return new PromRegistry(PromRegistry.OPENMETRICS_CONTENT_TYPE);
}

/** Everything a service registers at startup: build info + HTTP RED. */
export function standardMetrics(registry: Registry, defaultService: string, env: Record<string, string | undefined> = process.env): { identity: Required<BuildInfo>; http: HttpMetrics } {
  const identity = serviceIdentity(defaultService, env);
  registerBuildInfo(registry, identity);
  return { identity, http: new HttpMetrics(registry, identity.service) };
}

// ------------------------------------------------------------------------------------------------- tenant labels
/**
 * METRICS_TENANT_LABELS (Stage 7 step 2a): per-tenant / per-endpoint label values on the Stage 5-6 metrics that have
 * them. on (default, the local setting: the Stage 5/6 suites and the hot-tenant detector read them) | off (the cloud
 * values: every tenant / endpoint value folds into "__all__", one series, whatever the number of tenants).
 */
export function tenantLabelsEnabled(env: Record<string, string | undefined> = process.env): boolean {
  const v = (env.METRICS_TENANT_LABELS ?? 'on').toLowerCase();
  if (!['on', 'off', 'true', 'false', '1', '0'].includes(v)) throw new Error(`METRICS_TENANT_LABELS must be on or off, got "${env.METRICS_TENANT_LABELS}"`);
  return ['on', 'true', '1'].includes(v);
}
export const ALL_TENANTS = '__all__';
