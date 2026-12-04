// S5-F8 (step 9b): one HTTP attempt. undici, one Agent per endpoint:
//   connect timeout  WEBHOOK_CONNECT_TIMEOUT_MS (2 s)
//   headers / body   the endpoint's timeout_ms, and an overall AbortSignal.timeout(timeout_ms)
//   response body    read up to WEBHOOK_MAX_RESPONSE_BYTES (64 KiB), then the request is aborted (the status counts)
//   redirects        never followed here (step 10 follows them with re-validation)
import { Agent, request } from 'undici';
import type { DeliveryError, DeliveryResult } from './classify.js';

export interface EndpointTarget {
  endpoint_id: string;
  url: string;
  timeout_ms: number;
}

function errorKind(e: unknown): DeliveryError {
  const err = e as { code?: string; name?: string; cause?: { code?: string } };
  const code = err.code ?? err.cause?.code ?? '';
  if (code === 'UND_ERR_CONNECT_TIMEOUT') return 'connect_timeout';
  if (code === 'UND_ERR_HEADERS_TIMEOUT' || code === 'UND_ERR_BODY_TIMEOUT' || err.name === 'TimeoutError' || err.name === 'AbortError' || code === 'UND_ERR_ABORTED') return 'timeout';
  if (code === 'UND_ERR_HEADERS_OVERFLOW') return 'too_large_headers';
  return 'connection';
}

export class Deliverer {
  private readonly agents = new Map<string, { agent: Agent; timeoutMs: number }>();

  constructor(
    readonly connectTimeoutMs = 2_000,
    readonly maxResponseBytes = 65_536,
  ) {}

  private agentFor(ep: EndpointTarget): Agent {
    const cur = this.agents.get(ep.endpoint_id);
    if (cur && cur.timeoutMs === ep.timeout_ms) return cur.agent;
    if (cur) void cur.agent.close().catch(() => undefined);
    const agent = new Agent({ connect: { timeout: this.connectTimeoutMs }, headersTimeout: ep.timeout_ms, bodyTimeout: ep.timeout_ms, keepAliveTimeout: 10_000 });
    this.agents.set(ep.endpoint_id, { agent, timeoutMs: ep.timeout_ms });
    return agent;
  }

  async post(ep: EndpointTarget, body: string, headers: Record<string, string>): Promise<DeliveryResult> {
    const t0 = performance.now();
    const ms = () => performance.now() - t0;
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(new DOMException('delivery timed out', 'TimeoutError')), ep.timeout_ms);
    try {
      const res = await request(ep.url, { method: 'POST', headers, body, dispatcher: this.agentFor(ep), signal: ac.signal, maxRedirections: 0 } as any);
      let bytesRead = 0;
      let truncated = false;
      try {
        for await (const chunk of res.body) {
          bytesRead += (chunk as Buffer).length;
          if (bytesRead > this.maxResponseBytes) {
            truncated = true;
            break;
          }
        }
      } catch {
        /* the body failed mid-way: the status is what counts */
      }
      if (truncated) {
        ac.abort(new DOMException('response too large', 'AbortError'));
        res.body.destroy();
      }
      const ra = res.headers['retry-after'];
      return { status: res.statusCode, retryAfter: Array.isArray(ra) ? ra[0] : ra, truncated, bytesRead: Math.min(bytesRead, this.maxResponseBytes + 65_536), durationMs: ms() };
    } catch (e) {
      return { error: errorKind(e), errorMessage: String((e as Error)?.message ?? e).slice(0, 300), durationMs: ms() };
    } finally {
      clearTimeout(timer);
    }
  }

  async close(): Promise<void> {
    await Promise.all([...this.agents.values()].map((a) => a.agent.close().catch(() => undefined)));
    this.agents.clear();
  }
}
