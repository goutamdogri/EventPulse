// S5-F9: a dns.lookup-compatible function for the socket (undici Agent `connect: { lookup }`, net / tls connect).
//
// It resolves, validates EVERY address and hands the socket exactly the addresses it validated: the connection goes
// to an IP that passed the check (pinning). A DNS answer that changed since registration (rebinding: public then
// 127.0.0.1) is checked again here, at connect time, and the connection fails with SsrfBlockedError.
//
// Note: net / tls skip lookup() for an IP-literal host, so callers validate the URL (validateUrl) before connecting.
import type { LookupAddress, LookupOptions } from 'node:dns';
import { resolveAndValidate, systemResolver } from './resolve.js';
import type { Address, Resolver } from './resolve.js';
import type { IpLists } from './ip.js';

export type SsrfStage = 'register' | 'connect' | 'redirect';

export class SsrfBlockedError extends Error {
  readonly name = 'SsrfBlockedError';
  readonly code = 'ERR_SSRF_BLOCKED';
  constructor(
    readonly stage: SsrfStage,
    readonly reason: string,
    readonly host: string,
    readonly addresses: string[],
    message: string,
  ) {
    super(message);
  }
}

/** The SsrfBlockedError in an error's cause chain (undici may wrap the socket's error), if any. */
export function findSsrfError(e: unknown): SsrfBlockedError | null {
  for (let x: any = e, i = 0; x && i < 5; x = x.cause, i++) if (x instanceof SsrfBlockedError || x?.code === 'ERR_SSRF_BLOCKED') return x as SsrfBlockedError;
  return null;
}

type Callback = (err: NodeJS.ErrnoException | null, address: string | LookupAddress[], family?: number) => void;

export interface SafeLookupOptions {
  lists: IpLists;
  resolver?: Resolver;
  stage?: SsrfStage;
  /** Called for every block (metrics, audit) before the connection fails. */
  onBlock?: (e: SsrfBlockedError) => void;
}

export function safeLookup(o: SafeLookupOptions) {
  const resolver = o.resolver ?? systemResolver;
  const stage = o.stage ?? 'connect';
  return function lookup(hostname: string, options: LookupOptions | number | Callback, cb?: Callback): void {
    const callback = (typeof options === 'function' ? options : cb) as Callback;
    const opts: LookupOptions = typeof options === 'object' && options !== null ? options : typeof options === 'number' ? { family: options } : {};
    resolveAndValidate(hostname, o.lists, resolver).then(
      (r) => {
        if (!r.ok) {
          const err = new SsrfBlockedError(stage, r.reason, hostname, r.addresses.map((a) => a.address), r.message);
          o.onBlock?.(err);
          return callback(err as unknown as NodeJS.ErrnoException, '', 0);
        }
        const fam = opts.family === 'IPv4' ? 4 : opts.family === 'IPv6' ? 6 : (opts.family as number | undefined) || 0;
        const usable: Address[] = fam ? r.addresses.filter((a) => a.family === fam) : r.addresses;
        if (usable.length === 0) return callback(Object.assign(new Error(`getaddrinfo ENOTFOUND ${hostname}`), { code: 'ENOTFOUND' }), '', 0);
        if (opts.all) return callback(null, usable.map((a) => ({ address: a.address, family: a.family })));
        return callback(null, usable[0].address, usable[0].family);
      },
      (e) => callback(e as NodeJS.ErrnoException, '', 0),
    );
  };
}
