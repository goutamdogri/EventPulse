// The JSON body parser with a PER-REQUEST size limit: the tenant's max_payload_bytes set by the limits middleware
// (req.maxPayloadBytes), else BODY_LIMIT. A chunked body (no Content-Length) still gets its 413 while streaming.
import express from 'express';
import type { NextFunction, Request, RequestHandler, Response } from 'express';

/** "64kb", "1mb", "65536" -> bytes (the units body-parser accepts that we use). */
export function parseBytes(s: string): number {
  const m = String(s).trim().toLowerCase().match(/^(\d+(?:\.\d+)?)\s*(b|kb|mb|gb)?$/);
  if (!m) throw new Error(`bad byte size "${s}" (65536, 64kb, 1mb)`);
  const mult = { b: 1, kb: 1024, mb: 1024 ** 2, gb: 1024 ** 3 }[(m[2] ?? 'b') as 'b' | 'kb' | 'mb' | 'gb'];
  return Math.floor(Number(m[1]) * mult);
}

export interface LimitedRequest extends Request {
  tenantId?: string;
  /** Set by the limits middleware: this tenant's max_payload_bytes (never above BODY_LIMIT). */
  maxPayloadBytes?: number;
}

/** `onTooLarge`: called when the parser refuses a body while reading it (no or a lying Content-Length): the 413 by stream. */
export function perRequestJson(defaultLimitBytes: number, onTooLarge?: (req: LimitedRequest) => void): RequestHandler {
  const parsers = new Map<number, RequestHandler>();
  const parser = (limit: number) => {
    let p = parsers.get(limit);
    if (!p) {
      p = express.json({ limit });
      if (parsers.size < 1_000) parsers.set(limit, p); // limits are few (tenants share values); bounded anyway
    }
    return p;
  };
  return (req: Request, res: Response, next: NextFunction) => {
    const max = (req as LimitedRequest).maxPayloadBytes;
    const done: NextFunction = onTooLarge
      ? (err?: any) => {
          if (err?.type === 'entity.too.large') onTooLarge(req as LimitedRequest);
          next(err);
        }
      : next;
    return parser(max !== undefined ? Math.min(max, defaultLimitBytes) : defaultLimitBytes)(req, res, done);
  };
}
