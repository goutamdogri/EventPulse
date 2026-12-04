// S5-F9: the static checks of a webhook URL (no DNS). Pure.
//
// WHATWG parsing first: it lowercases and punycodes the host and normalizes IPv4 literals in any encoding
// (2130706433, 0x7f.1, 0177.0.0.1 all become 127.0.0.1), so the IP check below sees the address the socket would
// reach. Reasons (labels of ep_webhook_ssrf_blocked_total and the audit row):
//   bad_url, scheme, userinfo, port, hostname, blocked_name, downgrade, or the IP reason (loopback, private, ...)
import { blockedReason } from './ip.js';
import type { SsrfPolicy } from './policy.js';

export type UrlCheck =
  | { ok: true; url: URL; host: string; ip: string | null }
  | { ok: false; reason: string; message: string; host?: string };

/** Names that are internal by convention, whatever DNS says about them. */
const BLOCKED_SUFFIXES = ['.localhost', '.local', '.internal', '.localdomain', '.home.arpa', '.lan', '.intranet', '.corp'];
const LABEL = /^(?!-)[a-z0-9-]{1,63}(?<!-)$/;

const fail = (reason: string, message: string, host?: string): UrlCheck => ({ ok: false, reason, message, host });

export function defaultPort(u: URL): number {
  return u.port ? Number(u.port) : u.protocol === 'https:' ? 443 : 80;
}

/**
 * Validate `raw` (or a redirect's Location relative to `from`). `from` given and https: a hop to http is a
 * downgrade, blocked even where http is allowed.
 */
export function validateUrl(raw: string, policy: SsrfPolicy, from?: URL): UrlCheck {
  let u: URL;
  try {
    u = from ? new URL(raw, from) : new URL(raw);
  } catch {
    return fail('bad_url', 'not an absolute URL');
  }
  if (from && from.protocol === 'https:' && u.protocol === 'http:') return fail('downgrade', 'a redirect from https to http is not followed', u.hostname);
  if (u.protocol !== 'https:' && !(policy.allowHttp && u.protocol === 'http:')) return fail('scheme', policy.allowHttp ? 'must be http(s)' : 'must be https');
  if (u.username || u.password) return fail('userinfo', 'must not contain credentials');
  // the host first (a blocked address is the more telling reason), the port last
  let host = u.hostname;
  let ip: string | null = null;
  if (host.startsWith('[') || /^\d{1,3}(\.\d{1,3}){3}$/.test(host)) {
    ip = host.replace(/^\[(.*)\]$/, '$1');
    const why = blockedReason(ip, policy);
    if (why) return fail(why, `${ip} is a blocked address (${why})`, ip);
    host = ip;
  } else {
    if (host.endsWith('.')) host = host.slice(0, -1);
    if (host.length === 0 || host.length > 253) return fail('hostname', 'hostname must be 1-253 characters', host);
    const labels = host.split('.');
    if (labels.some((l) => !LABEL.test(l))) return fail('hostname', 'hostname must be letters, digits, hyphens and dots (IDNs as punycode)', host);
    if (labels.length < 2) return fail('blocked_name', `single-label host "${host}" is internal`, host);
    if (host === 'localhost' || BLOCKED_SUFFIXES.some((s) => host.endsWith(s))) return fail('blocked_name', `"${host}" is an internal name`, host);
  }
  const port = defaultPort(u);
  if (policy.allowedPorts !== 'any' && !policy.allowedPorts.has(port)) return fail('port', `port ${port} is not allowed (WEBHOOK_ALLOWED_PORTS: ${[...policy.allowedPorts].join(', ')})`, host);
  return { ok: true, url: u, host, ip };
}
