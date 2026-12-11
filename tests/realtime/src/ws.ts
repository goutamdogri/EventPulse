// A WebSocket test client: records every server frame (parsed JSON), resolves waiters on matching frames, and
// exposes the close code and reason. Uses the `ws` library so a test can set headers (Origin) like a browser would.

import WebSocket from 'ws';

export interface WsClient {
  ws: WebSocket;
  frames: any[];
  send(frame: unknown): void;
  /** Resolves with the next frame matching the predicate (already received ones included). */
  next(pred?: (f: any) => boolean, timeoutMs?: number): Promise<any>;
  /** Resolves with the close code and reason. */
  readonly closed: Promise<{ code: number; reason: string }>;
  close(code?: number): void;
}

export interface WsOpenResult {
  /** Set when the handshake was refused: the HTTP status the server answered with, its JSON body and Retry-After. */
  rejectedStatus?: number;
  rejectedBody?: any;
  retryAfter?: string;
  client?: WsClient;
}

/** Opens a WebSocket; resolves on open, or with the HTTP status when the upgrade is refused. */
export function wsConnect(url: string, opts: { origin?: string; headers?: Record<string, string> } = {}): Promise<WsOpenResult> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { origin: opts.origin, headers: opts.headers });
    const frames: any[] = [];
    const waiters: { pred: (f: any) => boolean; resolve: (f: any) => void }[] = [];
    const closed = new Promise<{ code: number; reason: string }>((r) => ws.on('close', (code, reason) => r({ code, reason: reason.toString() })));
    ws.on('message', (data) => {
      let f: any;
      try {
        f = JSON.parse(data.toString());
      } catch {
        f = { type: '__unparsable', raw: data.toString() };
      }
      frames.push(f);
      for (const w of [...waiters]) if (w.pred(f)) (waiters.splice(waiters.indexOf(w), 1), w.resolve(f));
    });
    ws.once('unexpected-response', (_req, res) => {
      let body = '';
      res.on('data', (c) => (body += c));
      res.on('end', () => {
        let parsed: any = null;
        try {
          parsed = JSON.parse(body);
        } catch {
          parsed = body;
        }
        const ra = res.headers['retry-after'];
        resolve({ rejectedStatus: res.statusCode, rejectedBody: parsed, ...(ra ? { retryAfter: String(ra) } : {}) });
        ws.terminate();
      });
    });
    ws.once('error', (e) => reject(e));
    ws.once('open', () => {
      ws.removeAllListeners('error');
      ws.on('error', () => {});
      resolve({
        client: {
          ws,
          frames,
          send: (f) => ws.send(typeof f === 'string' ? f : JSON.stringify(f)),
          next(pred = () => true, timeoutMs = 10_000) {
            const hit = frames.find(pred);
            if (hit) return Promise.resolve(hit);
            return new Promise((res, rej) => {
              const w = { pred, resolve: res };
              waiters.push(w);
              setTimeout(() => {
                const i = waiters.indexOf(w);
                if (i !== -1) (waiters.splice(i, 1), rej(new Error(`no matching frame within ${timeoutMs} ms; got ${JSON.stringify(frames.slice(-3))}`)));
              }, timeoutMs).unref();
            });
          },
          closed,
          close: (code = 1000) => ws.close(code),
        },
      });
    });
  });
}
