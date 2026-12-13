import { PATH_SSE } from '@eventpulse/realtime-protocol';
import { realtimeUrl, type OpenRequest, type OutgoingFrame, type Transport, type TransportCallbacks } from './transport';
import { parse } from './ws';

/** The subset of the browser's EventSource the transport uses (a fake in tests). */
export interface EventSourceLike {
  readonly readyState: number;
  onopen: ((ev: Event) => void) | null;
  onerror: ((ev: Event) => void) | null;
  addEventListener(type: string, listener: (ev: MessageEvent) => void): void;
  close(): void;
}
export type EventSourceCtor = new (url: string) => EventSourceLike;

const CLOSED = 2;

/** Every server frame type: SSE sends each frame as an event named after its type (protocol §4.4). */
export const SSE_EVENTS = [
  'hello',
  'snapshot',
  'update',
  'resync',
  'resumed',
  'status',
  'idle',
  'goaway',
  'error',
  'close',
  'pong',
] as const;

/**
 * Server-Sent Events: `GET /v1/realtime/sse?ticket=&subs=` (protocol §4.4, §6.4). One-way, so the subscriptions are
 * fixed per connection; changing them means a new connection (the core does that).
 *
 * Reconnects: on a network drop the browser's EventSource reconnects by itself (same URL, the `ep_rt` session
 * cookie, `Last-Event-ID`), and the gateway resumes. When that fails (no or expired cookie: 401), the EventSource
 * gives up (readyState CLOSED) and this reports a close without a code; the core then gets a new ticket and opens a
 * new one with `last_event_id` in the URL. A server-side close arrives as a `close` event with the WebSocket code.
 */
export class SseTransport implements Transport {
  readonly kind = 'sse' as const;
  readonly bidirectional = false;
  /** id of the last event received: what a new EventSource resumes from */
  lastEventId: string | undefined;
  private es: EventSourceLike | null = null;
  private readonly Ctor: EventSourceCtor;
  private readonly base: Location | URL | undefined;

  constructor(Ctor?: EventSourceCtor, base?: Location | URL) {
    this.Ctor = Ctor ?? (EventSource as unknown as EventSourceCtor);
    this.base = base;
  }

  open(req: OpenRequest, cb: TransportCallbacks): void {
    const url = realtimeUrl(PATH_SSE, 'http', this.base);
    url.searchParams.set('ticket', req.ticket);
    url.searchParams.set('subs', JSON.stringify(req.subs));
    if (req.lastEventId) url.searchParams.set('last_event_id', req.lastEventId);
    this.lastEventId = req.lastEventId;
    const es = new this.Ctor(url.toString());
    this.es = es;

    const done = (code: number | undefined, reason: string) => {
      if (this.es !== es) return;
      this.es = null;
      es.close();
      cb.onClose(code, reason);
    };
    es.onopen = () => cb.onOpen();
    es.onerror = () => {
      // CONNECTING: the browser is retrying on its own (cookie resume); CLOSED: it gave up
      if (es.readyState === CLOSED) done(undefined, 'stream failed');
    };
    for (const type of SSE_EVENTS) {
      es.addEventListener(type, (ev) => {
        if (this.es !== es) return;
        if (ev.lastEventId) this.lastEventId = ev.lastEventId;
        const frame = parse(ev.data);
        if (!frame) return;
        if (frame.type === 'close') done(frame.code, frame.reason);
        else cb.onFrame(frame);
      });
    }
  }

  /** One-way: client frames cannot be sent over SSE. */
  send(_frame: OutgoingFrame): void {}

  close(): void {
    const es = this.es;
    this.es = null;
    es?.close();
  }
}
