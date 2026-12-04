// S5-F8 (step 9b) + S5-F9 (step 10): one HTTP delivery. undici, Agents per endpoint:
//   connect timeout  WEBHOOK_CONNECT_TIMEOUT_MS (2 s)
//   headers / body   the endpoint's timeout_ms, and an overall AbortSignal.timeout(timeout_ms) across every hop
//   response body    read up to WEBHOOK_MAX_RESPONSE_BYTES (64 KiB), then the request is aborted (the status counts)
//   SSRF (10)        the URL is checked again (validateUrl) before every hop: the policy may be stricter than when
//                    the endpoint was registered, and an IP-literal host never reaches the DNS lookup below.
//                    The sockets resolve through safeLookup: every address checked at CONNECT time, and the socket
//                    goes to an address that passed (pinning, against DNS rebinding).
//   redirects (10)   followed manually, at most WEBHOOK_MAX_REDIRECTS (2): each Location is validated (https -> http
//                    is a downgrade, refused) and its connection goes through safeLookup too. The same POST (body and
//                    signature) is sent to the next hop.
import { isIP } from 'node:net';
import { Agent, request } from 'undici';
import { findSsrfError, safeLookup, systemResolver, validateUrl } from '@eventpulse/ssrf-guard';
import type { Resolver, SsrfPolicy, SsrfStage } from '@eventpulse/ssrf-guard';
import { DEFAULT_POLICY } from '@eventpulse/ssrf-guard';
import type { DeliveryError, DeliveryResult } from './classify.js';

export interface EndpointTarget {
  endpoint_id: string;
  url: string;
  timeout_ms: number;
}

const REDIRECTS = new Set([301, 302, 303, 307, 308]);

function errorKind(e: unknown): DeliveryError {
  const err = e as { code?: string; name?: string; cause?: { code?: string } };
  const code = err.code ?? err.cause?.code ?? '';
  if (code === 'UND_ERR_CONNECT_TIMEOUT') return 'connect_timeout';
  if (code === 'UND_ERR_HEADERS_TIMEOUT' || code === 'UND_ERR_BODY_TIMEOUT' || err.name === 'TimeoutError' || err.name === 'AbortError' || code === 'UND_ERR_ABORTED') return 'timeout';
  if (code === 'UND_ERR_HEADERS_OVERFLOW') return 'too_large_headers';
  return 'connection';
}

export interface SsrfOptions {
  policy: SsrfPolicy;
  resolver?: Resolver;
}

export class Deliverer {
  private readonly agents = new Map<string, { agent: Agent; timeoutMs: number }>();
  private readonly policy: SsrfPolicy;
  private readonly resolver: Resolver;

  constructor(
    readonly connectTimeoutMs = 2_000,
    readonly maxResponseBytes = 65_536,
    ssrf: SsrfOptions = { policy: DEFAULT_POLICY },
  ) {
    this.policy = ssrf.policy;
    this.resolver = ssrf.resolver ?? systemResolver;
  }

  /** One Agent per endpoint and stage: the first hop's connections are 'connect', a redirect's are 'redirect'. */
  private agentFor(ep: EndpointTarget, stage: SsrfStage): Agent {
    const k = `${ep.endpoint_id}\u0000${stage}`;
    const cur = this.agents.get(k);
    if (cur && cur.timeoutMs === ep.timeout_ms) return cur.agent;
    if (cur) void cur.agent.close().catch(() => undefined);
    const lookup = safeLookup({ lists: this.policy, resolver: this.resolver, stage });
    const agent = new Agent({ connect: { timeout: this.connectTimeoutMs, lookup: lookup as any }, headersTimeout: ep.timeout_ms, bodyTimeout: ep.timeout_ms, keepAliveTimeout: 10_000 });
    this.agents.set(k, { agent, timeoutMs: ep.timeout_ms });
    return agent;
  }

  /** POST `body` (the exact bytes that were signed) to the endpoint, following redirects under the SSRF rules. */
  async post(ep: EndpointTarget, body: Buffer | string, headers: Record<string, string>): Promise<DeliveryResult> {
    const t0 = performance.now();
    const ms = () => performance.now() - t0;
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(new DOMException('delivery timed out', 'TimeoutError')), ep.timeout_ms);
    let url = ep.url;
    let stage: SsrfStage = 'connect';
    let hops = 0;
    try {
      const first = validateUrl(url, this.policy);
      if (!first.ok) return { error: 'ssrf_blocked', errorMessage: first.message, ssrf: { stage, reason: first.reason, url, ips: first.host && isIP(first.host) ? [first.host] : [] }, durationMs: ms() };
      let current = first.url;
      for (;;) {
        let res;
        try {
          res = await request(current.href, { method: 'POST', headers, body, dispatcher: this.agentFor(ep, stage), signal: ac.signal, maxRedirections: 0 } as any);
        } catch (e) {
          const s = findSsrfError(e);
          if (s) return { error: 'ssrf_blocked', errorMessage: s.message, ssrf: { stage, reason: s.reason, url: current.href, ips: s.addresses }, durationMs: ms(), redirects: hops };
          throw e;
        }
        const location = res.headers.location;
        if (REDIRECTS.has(res.statusCode)) {
          await res.body.dump({ limit: this.maxResponseBytes }).catch(() => undefined);
          const loc = Array.isArray(location) ? location[0] : location;
          if (!loc) return { status: res.statusCode, redirectStop: 'no_location', durationMs: ms(), redirects: hops };
          if (hops >= this.policy.maxRedirects) return { status: res.statusCode, redirectStop: 'too_many', durationMs: ms(), redirects: hops };
          const next = validateUrl(loc, this.policy, current);
          if (!next.ok) return { error: 'ssrf_blocked', errorMessage: next.message, ssrf: { stage: 'redirect', reason: next.reason, url: safeHref(loc, current), ips: next.host && isIP(next.host) ? [next.host] : [] }, durationMs: ms(), redirects: hops + 1 };
          current = next.url;
          stage = 'redirect';
          hops++;
          continue;
        }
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
        return { status: res.statusCode, retryAfter: Array.isArray(ra) ? ra[0] : ra, truncated, bytesRead: Math.min(bytesRead, this.maxResponseBytes + 65_536), durationMs: ms(), redirects: hops };
      }
    } catch (e) {
      return { error: errorKind(e), errorMessage: String((e as Error)?.message ?? e).slice(0, 300), durationMs: ms(), redirects: hops };
    } finally {
      clearTimeout(timer);
    }
  }

  async close(): Promise<void> {
    await Promise.all([...this.agents.values()].map((a) => a.agent.close().catch(() => undefined)));
    this.agents.clear();
  }
}

function safeHref(loc: string, base: URL): string {
  try {
    return new URL(loc, base).href;
  } catch {
    return loc.slice(0, 200);
  }
}
