// S5-F9: name -> addresses, and the check that EVERY address may be reached.
//
// systemResolver uses dns.lookup (getaddrinfo: /etc/hosts and DNS), the same answer the socket would get. The
// resolver is injectable: mapResolver answers from a table first (tests; WEBHOOK_FAKE_DNS), with a SEQUENCE per host
// to simulate DNS rebinding (public at the first lookup, 127.0.0.1 at the next).
import { promises as dns } from 'node:dns';
import { isIP } from 'node:net';
import { blockedReason } from './ip.js';
import type { IpLists } from './ip.js';

export interface Address {
  address: string;
  family: 4 | 6;
}

export type Resolver = (host: string) => Promise<Address[]>;

export const systemResolver: Resolver = async (host) => {
  const r = await dns.lookup(host, { all: true, verbatim: true });
  return r.map((a) => ({ address: a.address, family: a.family === 6 ? 6 : 4 }));
};

const toAddr = (ip: string): Address => ({ address: ip, family: isIP(ip) === 6 ? 6 : 4 });

/** host -> ["ip", ...] (always), or [["ip"], ["ip"]] (the n-th lookup gets the n-th answer, the last one sticks). */
export function mapResolver(map: Record<string, string[] | string[][]>, fallback?: Resolver): Resolver {
  const n = new Map<string, number>();
  return async (host) => {
    const k = host.toLowerCase().replace(/\.$/, '');
    const v = map[k];
    if (v === undefined) {
      if (fallback) return fallback(host);
      throw Object.assign(new Error(`getaddrinfo ENOTFOUND ${host}`), { code: 'ENOTFOUND' });
    }
    if (v.length > 0 && Array.isArray(v[0])) {
      const seq = v as string[][];
      const i = n.get(k) ?? 0;
      n.set(k, i + 1);
      return seq[Math.min(i, seq.length - 1)].map(toAddr);
    }
    return (v as string[]).map(toAddr);
  };
}

export type ResolveCheck =
  | { ok: true; addresses: Address[] }
  | { ok: false; reason: string; message: string; addresses: Address[] };

/** Resolve all A / AAAA: one blocked address blocks the host (an attacker controls which one a client picks). */
export async function resolveAndValidate(host: string, lists: IpLists, resolver: Resolver = systemResolver): Promise<ResolveCheck> {
  let addresses: Address[];
  if (isIP(host)) addresses = [toAddr(host)];
  else {
    try {
      addresses = await resolver(host);
    } catch (e) {
      return { ok: false, reason: 'unresolvable', message: `${host} does not resolve (${(e as { code?: string }).code ?? (e as Error).message})`, addresses: [] };
    }
  }
  if (addresses.length === 0) return { ok: false, reason: 'unresolvable', message: `${host} has no A / AAAA records`, addresses };
  for (const a of addresses) {
    const why = blockedReason(a.address, lists);
    if (why) return { ok: false, reason: why, message: `${host} resolves to ${a.address}, a blocked address (${why})`, addresses };
  }
  return { ok: true, addresses };
}
