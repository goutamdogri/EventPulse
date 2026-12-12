// S5-F9: the SSRF policy, from env (admin-api and the notifier read the same variables).
//
//   WEBHOOK_ALLOW_HTTP      true = http:// allowed too (local webhook-sim only); https otherwise
//   WEBHOOK_ALLOWED_PORTS   ports a webhook URL may use (443,8443); "any" for local tests (the sim's random port)
//   WEBHOOK_DENY_CIDRS      extra blocked ranges, on top of the built-in table
//   WEBHOOK_ALLOW_CIDRS     dev only: ranges let through despite the table (webhook-sim on loopback). Refused when
//                           NODE_ENV=production.
//   WEBHOOK_MAX_REDIRECTS   redirects the notifier follows, each one re-validated (2)
//   WEBHOOK_FAKE_DNS        tests only: JSON {host: [ip, ...]} answered instead of DNS (refused in production)
//
// Also read (Stage 7 config docs):
//   NODE_ENV   production refuses the development-only webhook settings (WEBHOOK_ALLOW_CIDRS, WEBHOOK_ALLOWED_PORTS=any, WEBHOOK_FAKE_DNS); the images set production
import type { Cidr, IpLists } from './ip.js';
import { parseCidrList } from './ip.js';
import type { Resolver } from './resolve.js';
import { mapResolver, systemResolver } from './resolve.js';

export interface SsrfPolicy extends IpLists {
  allowHttp: boolean;
  allowedPorts: ReadonlySet<number> | 'any';
  deny: readonly Cidr[];
  allow: readonly Cidr[];
  maxRedirects: number;
}

export const DEFAULT_POLICY: SsrfPolicy = { allowHttp: false, allowedPorts: new Set([443, 8443]), deny: [], allow: [], maxRedirects: 2 };

export function loadSsrfPolicy(env: Record<string, string | undefined> = process.env): SsrfPolicy {
  const prod = env.NODE_ENV === 'production';
  const allow = parseCidrList(env.WEBHOOK_ALLOW_CIDRS, 'WEBHOOK_ALLOW_CIDRS');
  if (prod && allow.length) throw new Error('WEBHOOK_ALLOW_CIDRS is for local development only and is refused when NODE_ENV=production');
  const portsRaw = (env.WEBHOOK_ALLOWED_PORTS ?? '443,8443').trim();
  let allowedPorts: SsrfPolicy['allowedPorts'];
  if (portsRaw === 'any') {
    if (prod) throw new Error('WEBHOOK_ALLOWED_PORTS=any is refused when NODE_ENV=production');
    allowedPorts = 'any';
  } else {
    const ports = portsRaw.split(',').map((s) => s.trim()).filter(Boolean).map(Number);
    if (ports.length === 0 || ports.some((p) => !Number.isInteger(p) || p < 1 || p > 65535)) throw new Error(`WEBHOOK_ALLOWED_PORTS: "${portsRaw}" is not a list of ports (or "any")`);
    allowedPorts = new Set(ports);
  }
  const maxRedirects = Number(env.WEBHOOK_MAX_REDIRECTS ?? 2);
  if (!Number.isInteger(maxRedirects) || maxRedirects < 0 || maxRedirects > 10) throw new Error('WEBHOOK_MAX_REDIRECTS must be an integer in [0, 10]');
  return {
    allowHttp: env.WEBHOOK_ALLOW_HTTP === 'true',
    allowedPorts,
    deny: parseCidrList(env.WEBHOOK_DENY_CIDRS, 'WEBHOOK_DENY_CIDRS'),
    allow,
    maxRedirects,
  };
}

/** The resolver: DNS (getaddrinfo, like the socket itself), or WEBHOOK_FAKE_DNS answers first in tests. */
export function loadResolver(env: Record<string, string | undefined> = process.env): Resolver {
  const raw = env.WEBHOOK_FAKE_DNS;
  if (!raw) return systemResolver;
  if (env.NODE_ENV === 'production') throw new Error('WEBHOOK_FAKE_DNS is for tests only and is refused when NODE_ENV=production');
  let map: unknown;
  try {
    map = JSON.parse(raw);
  } catch {
    throw new Error('WEBHOOK_FAKE_DNS must be JSON: {"host": ["ip", ...]}');
  }
  return mapResolver(map as Record<string, string[] | string[][]>, systemResolver);
}
