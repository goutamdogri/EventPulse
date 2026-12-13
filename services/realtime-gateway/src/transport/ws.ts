// WebSocket transport (plan steps 1.3 and 2.5). The handshake runs in the HTTP server's `upgrade` event BEFORE
// handleUpgrade: a refused client gets a plain HTTP response (401/403/429/503 + JSON body) and the socket is closed,
// so no WebSocket ever exists for it. maxPayload = GW_MAX_CLIENT_FRAME_BYTES: ws closes a bigger frame with 1009.
// No per-message deflate (a step 9 knob).

import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import { WebSocketServer } from 'ws';
import type { WebSocket } from 'ws';
import type { Transport } from './types.js';

export class WsTransport implements Transport {
  readonly kind = 'ws' as const;
  constructor(readonly ws: WebSocket) {}
  send(frame: string): void {
    if (this.ws.readyState === this.ws.OPEN) this.ws.send(frame);
  }
  bufferedBytes(): number {
    return this.ws.bufferedAmount;
  }
  close(code: number, reason: string): void {
    // A close reason is at most 123 bytes.
    this.ws.close(code, Buffer.from(reason).subarray(0, 123).toString());
  }
  terminate(): void {
    this.ws.terminate();
  }
  heartbeat(): void {
    if (this.ws.readyState === this.ws.OPEN) this.ws.ping();
  }
}

/**
 * deflate (GW_PERMESSAGE_DEFLATE, step 9): permessage-deflate for frames of 1 KB or more, when the client offers it.
 * No server context takeover: no zlib window is kept per connection between frames (memory per connection stays flat;
 * repeated keys of one frame still compress). Off by default: the trade (CPU for bytes) is measured in perf-budget.md.
 */
export function createWsServer(maxPayload: number, deflate = false): WebSocketServer {
  const perMessageDeflate = deflate ? { threshold: 1024, serverNoContextTakeover: true, clientNoContextTakeover: true } : false;
  return new WebSocketServer({ noServer: true, maxPayload, perMessageDeflate, clientTracking: false });
}

/** Refuse an upgrade with a plain HTTP response. */
export function refuseUpgrade(socket: Duplex, status: number, body: Record<string, unknown>, headers: Record<string, string> = {}): void {
  const text = JSON.stringify(body);
  const reason = STATUS_TEXT[status] ?? 'Error';
  const head = [`HTTP/1.1 ${status} ${reason}`, 'Content-Type: application/json', 'Cache-Control: no-store', `Content-Length: ${Buffer.byteLength(text)}`, 'Connection: close', ...Object.entries(headers).map(([k, v]) => `${k}: ${v}`)];
  if (socket.writable) socket.end(`${head.join('\r\n')}\r\n\r\n${text}`);
  else socket.destroy();
}

const STATUS_TEXT: Record<number, string> = { 400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden', 404: 'Not Found', 429: 'Too Many Requests', 503: 'Service Unavailable' };

/** The client IP: the socket's peer. Behind Envoy (step 8) the edge's X-Forwarded-For is trusted only when configured. */
export function peerIp(req: IncomingMessage): string {
  return req.socket.remoteAddress ?? 'unknown';
}
