import { PATH_WS, type ServerFrame } from '@eventpulse/realtime-protocol';
import { realtimeUrl, type OpenRequest, type OutgoingFrame, type Transport, type TransportCallbacks } from './transport';
import { debug } from '../lib/debug';

/** The subset of the browser's WebSocket the transport uses (a fake in tests). */
export interface WebSocketLike {
  readonly readyState: number;
  onopen: ((ev: Event) => void) | null;
  onmessage: ((ev: MessageEvent) => void) | null;
  onclose: ((ev: CloseEvent) => void) | null;
  onerror: ((ev: Event) => void) | null;
  send(data: string): void;
  close(code?: number, reason?: string): void;
}
export type WebSocketCtor = new (url: string) => WebSocketLike;

const OPEN = 1;

/**
 * WebSocket: `GET /v1/realtime/ws?ticket=` on the page's own origin. A refused handshake (401/403/429/503) is not
 * visible to browser code: it shows as a close without a server code (1006), and the connection core treats it like
 * any failed attempt (new ticket, backoff).
 */
export class WsTransport implements Transport {
  readonly kind = 'ws' as const;
  readonly bidirectional = true;
  private ws: WebSocketLike | null = null;
  private readonly Ctor: WebSocketCtor;
  private readonly base: Location | URL | undefined;

  constructor(Ctor?: WebSocketCtor, base?: Location | URL) {
    this.Ctor = Ctor ?? (WebSocket as unknown as WebSocketCtor);
    this.base = base;
  }

  open(req: OpenRequest, cb: TransportCallbacks): void {
    const url = realtimeUrl(PATH_WS, 'ws', this.base);
    url.searchParams.set('ticket', req.ticket);
    const ws = new this.Ctor(url.toString());
    this.ws = ws;
    ws.onopen = () => cb.onOpen();
    ws.onmessage = (ev) => {
      const frame = parse(ev.data);
      if (frame) cb.onFrame(frame);
    };
    ws.onclose = (ev) => {
      if (this.ws !== ws) return; // closed by us: no callback
      this.ws = null;
      // 1005 (no status) and 1006 (abnormal) carry no server code
      cb.onClose(ev.code === 1005 || ev.code === 1006 ? undefined : ev.code, ev.reason);
    };
    ws.onerror = () => {
      // always followed by onclose
    };
  }

  send(frame: OutgoingFrame): void {
    if (this.ws?.readyState === OPEN) this.ws.send(JSON.stringify(frame));
  }

  close(): void {
    const ws = this.ws;
    this.ws = null;
    if (ws) {
      ws.onopen = ws.onmessage = ws.onerror = null;
      ws.close(1000, 'client');
    }
  }
}

/** Never throws on what the server sends: a frame that is not a JSON object with a string `type` is dropped. */
export function parse(data: unknown): ServerFrame | null {
  if (typeof data !== 'string') return null;
  try {
    const v: unknown = JSON.parse(data);
    if (v && typeof v === 'object' && typeof (v as { type?: unknown }).type === 'string') return v as ServerFrame;
  } catch {
    // fall through
  }
  debug('dropped a malformed frame', data.slice(0, 80));
  return null;
}
