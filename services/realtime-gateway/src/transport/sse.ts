// Server-Sent Events transport (plan steps 1.3 and 2.5). One-way: the subscriptions are fixed by the URL
// (`subs` = URL-encoded JSON array of subscribe specs). Every server frame is one event, `event: <frame.type>`,
// `data: <the same JSON as on WS>`, `id: <boot>.<session>.<seqs>` (step 5: what Last-Event-ID resumes from). A server-side close is a final event
// `close` { code, reason } (EventSource has no close code), then the stream ends.

import type { ServerResponse } from 'node:http';
import type { Transport } from './types.js';

export class SseTransport implements Transport {
  readonly kind = 'sse' as const;
  private ended = false;

  constructor(readonly res: ServerResponse) {}

  /** Status line and headers, flushed at once; `retry` tells EventSource how long to wait before reconnecting. */
  open(): void {
    this.res.writeHead(200, {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache, no-transform',
      'x-accel-buffering': 'no',
      connection: 'keep-alive',
    });
    this.res.flushHeaders();
    this.res.write('retry: 3000\n\n');
  }

  send(frame: string, id?: string): void {
    if (this.ended) return;
    const type = /^\{"type":"([a-z_]+)"/.exec(frame)?.[1] ?? 'message';
    this.res.write(`${id ? `id: ${id}\n` : ''}event: ${type}\ndata: ${frame}\n\n`);
  }

  bufferedBytes(): number {
    return this.res.writableLength;
  }

  close(code: number, reason: string): void {
    if (this.ended) return;
    this.res.write(`event: close\ndata: ${JSON.stringify({ type: 'close', code, reason })}\n\n`);
    this.ended = true;
    this.res.end();
  }

  terminate(): void {
    this.ended = true;
    this.res.destroy();
  }

  heartbeat(): void {
    if (!this.ended) this.res.write(`: hb ${Date.now()}\n\n`);
  }
}
