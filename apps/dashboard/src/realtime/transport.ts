import type { ClientFrame, ResumeRequest, ServerFrame, SubscribeFrame } from '@eventpulse/realtime-protocol';

// One realtime connection's wire, whatever carries it: WebSocket, Server-Sent Events, or the in-page mock gateway.
// The connection core (connection.ts) drives every transport the same way; only these classes know the wire.

/**
 * A subscription as the client asks for it (protocol §4.1, §4.5): an aggregates series names its metric, window and
 * types; the alerts and usage channels take none of those (the gateway refuses them: `bad_request`).
 */
export type SubscribeSpec =
  | (Pick<SubscribeFrame, 'id' | 'metric' | 'window' | 'types' | 'top' | 'max_hz'> & { channel: 'aggregates' })
  | { id: string; channel: 'alerts' | 'usage'; max_hz?: number };

/** What the client sends: the protocol's client frames, with `subscribe` in the shape above. */
export type OutgoingFrame =
  | Exclude<ClientFrame, SubscribeFrame>
  | (SubscribeSpec & { type: 'subscribe'; resume?: ResumeRequest });

export interface TransportCallbacks {
  /** the wire is up; frames follow (the first should be `hello`) */
  onOpen(): void;
  onFrame(frame: ServerFrame): void;
  /**
   * The wire is gone. `code` is the WebSocket close code, or the code of an SSE `close` event; `undefined` when the
   * connection failed without one (network error, refused handshake).
   */
  onClose(code: number | undefined, reason: string): void;
}

export interface OpenRequest {
  /** a fresh single-use ticket (protocol §3.1) */
  ticket: string;
  /** every subscription the connection should carry; SSE fixes them in the URL, WebSocket sends them after hello */
  subs: SubscribeSpec[];
  /** SSE: the last event id seen, to resume a new EventSource (protocol §6.4) */
  lastEventId?: string;
}

export interface Transport {
  readonly kind: TransportKind;
  /** WebSocket and the mock send client frames; SSE is one-way (subscriptions are fixed per connection). */
  readonly bidirectional: boolean;
  open(req: OpenRequest, cb: TransportCallbacks): void;
  send(frame: OutgoingFrame): void;
  /** close from our side; no onClose callback follows */
  close(): void;
}

export type TransportKind = 'ws' | 'sse' | 'mock';

export type TransportFactory = () => Transport;

/** Same origin always (edge or the Vite proxy): the ticket response's absolute URLs are not used. */
export function realtimeUrl(path: string, protocol: 'ws' | 'http', base: Location | URL = window.location): URL {
  const u = new URL(path, base.href);
  if (protocol === 'ws') u.protocol = u.protocol === 'https:' ? 'wss:' : 'ws:';
  return u;
}
