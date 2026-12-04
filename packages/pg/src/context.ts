// Per-request read context (Stage 6, step 2b, S6-F2): which nodes answered this request's reads, and the consistency
// the caller asked for. AsyncLocalStorage, so nothing is threaded through controllers and services.
//
//   readContextMiddleware()   Express middleware: parses ?consistency=strong|eventual (400 otherwise), runs the rest of
//                             the request inside a context, and sets X-EP-Read-Source just before the headers go out:
//                             primary | replica | mixed (absent when the request read nothing from Postgres, e.g. all
//                             from cache; a load coalesced into another request's single-flight is recorded there).
//   requestedConsistency()    'eventual' when the caller opted in, else 'strong' (also outside any request)
//   recordReadSource(t)       called by ReadRouter for every answer

import { AsyncLocalStorage } from 'node:async_hooks';

export type Consistency = 'strong' | 'eventual';
export const READ_SOURCE_HEADER = 'X-EP-Read-Source';
export const CONSISTENCIES: readonly Consistency[] = ['strong', 'eventual'];

interface ReadContext {
  sources: Set<'primary' | 'replica'>;
  consistency: Consistency;
}

const als = new AsyncLocalStorage<ReadContext>();

export function runWithReadContext<T>(fn: () => T, consistency: Consistency = 'strong'): T {
  return als.run({ sources: new Set(), consistency }, fn);
}

export function recordReadSource(t: 'primary' | 'replica'): void {
  als.getStore()?.sources.add(t);
}

export function requestedConsistency(): Consistency {
  return als.getStore()?.consistency ?? 'strong';
}

/** primary | replica | mixed | null (no read recorded, or outside a context). */
export function readSourceSummary(): string | null {
  const s = als.getStore()?.sources;
  if (!s || s.size === 0) return null;
  return s.size > 1 ? 'mixed' : [...s][0];
}

interface Req { url?: string; query?: Record<string, unknown> }
interface Res {
  writeHead: (...a: any[]) => any;
  setHeader(name: string, v: string): any;
  headersSent?: boolean;
  statusCode?: number;
  end: (...a: any[]) => any;
}

/** header: set X-EP-Read-Source (default true). consistency: parse ?consistency= (default true; false for services
 * whose endpoints have nothing a caller could read eventually, e.g. query-api: only its auth reads Postgres). */
export function readContextMiddleware(opts: { header?: boolean; consistency?: boolean } = {}) {
  const header = opts.header ?? true;
  const parse = opts.consistency ?? true;
  return (req: Req, res: Res, next: (e?: unknown) => void) => {
    const raw = parse ? consistencyParam(req) : undefined;
    if (raw !== undefined && !CONSISTENCIES.includes(raw as Consistency)) {
      res.statusCode = 400;
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ statusCode: 400, error: 'Bad Request', message: `consistency must be one of ${CONSISTENCIES.join(', ')}` }));
      return;
    }
    runWithReadContext(() => {
      if (header) {
        const store = als.getStore()!;
        const writeHead = res.writeHead.bind(res);
        res.writeHead = (...a: any[]) => {
          const s = store.sources;
          if (s.size > 0 && !res.headersSent) res.setHeader(READ_SOURCE_HEADER, s.size > 1 ? 'mixed' : [...s][0]);
          return writeHead(...a);
        };
      }
      next();
    }, (raw as Consistency | undefined) ?? 'strong');
  };
}

function consistencyParam(req: Req): string | undefined {
  const q = req.query?.consistency;
  if (typeof q === 'string') return q;
  if (!req.url) return undefined;
  const i = req.url.indexOf('?');
  return i < 0 ? undefined : (new URLSearchParams(req.url.slice(i + 1)).get('consistency') ?? undefined);
}
