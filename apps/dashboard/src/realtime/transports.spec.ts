import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CloseCode, PROTOCOL_VERSION, closeAction, type ServerFrame } from '@eventpulse/realtime-protocol';
import { WsTransport, parse, type WebSocketLike } from './ws';
import { SseTransport, type EventSourceLike } from './sse';
import { RealtimeConnection, type TicketResult } from './connection';
import type { SubscribeSpec, TransportCallbacks } from './transport';

const BASE = new URL('https://dash.example.test/#/overview');

class FakeWs implements WebSocketLike {
  static all: FakeWs[] = [];
  readyState = 0;
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  sent: string[] = [];
  closedWith: [number?, string?] | null = null;
  readonly url: string;
  constructor(url: string) {
    this.url = url;
    FakeWs.all.push(this);
  }
  send(d: string) {
    this.sent.push(d);
  }
  close(code?: number, reason?: string) {
    this.closedWith = [code, reason];
  }
  serverOpen() {
    this.readyState = 1;
    this.onopen?.(new Event('open'));
  }
  serverSend(f: unknown) {
    this.onmessage?.(new MessageEvent('message', { data: typeof f === 'string' ? f : JSON.stringify(f) }));
  }
  serverClose(code: number, reason = '') {
    this.readyState = 3;
    this.onclose?.(new CloseEvent('close', { code, reason }));
  }
}

class FakeEs implements EventSourceLike {
  static all: FakeEs[] = [];
  readyState = 0;
  onopen: ((ev: Event) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  listeners = new Map<string, ((ev: MessageEvent) => void)[]>();
  closed = false;
  readonly url: URL;
  constructor(url: string) {
    this.url = new URL(url);
    FakeEs.all.push(this);
  }
  addEventListener(type: string, fn: (ev: MessageEvent) => void) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]);
  }
  close() {
    this.closed = true;
    this.readyState = 2;
  }
  serverOpen() {
    this.readyState = 1;
    this.onopen?.(new Event('open'));
  }
  emit(f: ServerFrame, id?: string) {
    const ev = new MessageEvent(f.type, { data: JSON.stringify(f), lastEventId: id ?? '' });
    for (const fn of this.listeners.get(f.type) ?? []) fn(ev);
  }
  fail(giveUp: boolean) {
    this.readyState = giveUp ? 2 : 0;
    this.onerror?.(new Event('error'));
  }
}

const cb = () => {
  const frames: ServerFrame[] = [];
  const closes: [number | undefined, string][] = [];
  const c: TransportCallbacks = {
    onOpen: vi.fn(),
    onFrame: (f) => frames.push(f),
    onClose: (code, r) => closes.push([code, r]),
  };
  return { c, frames, closes };
};

const hello = {
  type: 'hello',
  protocol: PROTOCOL_VERSION,
  session: 'S1',
  boot: 'B1',
  instance: 'gw-a',
  heartbeat_ms: 15_000,
  max_hz: 4,
  server_time: 0,
  limits: { max_subs: 20, max_types_per_sub: 50, max_frame_bytes: 4096, client_msg_rate: 20 },
} as const satisfies ServerFrame;

beforeEach(() => {
  FakeWs.all = [];
  FakeEs.all = [];
});

describe('WebSocket transport', () => {
  it('connects to /v1/realtime/ws on the page origin (wss for https) with only the ticket in the URL', () => {
    const t = new WsTransport(FakeWs, BASE);
    t.open({ ticket: 'tk.1', subs: [] }, cb().c);
    const u = new URL(FakeWs.all[0]!.url);
    expect(u.protocol).toBe('wss:');
    expect(u.host).toBe('dash.example.test');
    expect(u.pathname).toBe('/v1/realtime/ws');
    expect([...u.searchParams.keys()]).toEqual(['ticket']);
  });

  it('JSON frames both ways; a malformed frame is dropped, not thrown', () => {
    const t = new WsTransport(FakeWs, BASE);
    const { c, frames } = cb();
    t.open({ ticket: 'tk', subs: [] }, c);
    const ws = FakeWs.all[0]!;
    t.send({ type: 'ping', ts: 1 });
    expect(ws.sent).toEqual([]); // not open yet: nothing is queued blindly
    ws.serverOpen();
    t.send({ type: 'ping', ts: 1 });
    expect(ws.sent).toEqual(['{"type":"ping","ts":1}']);
    ws.serverSend('not json');
    ws.serverSend('{"no":"type"}');
    ws.serverSend(hello);
    expect(frames).toEqual([hello]);
    expect(parse(42)).toBeNull();
  });

  it('server close codes pass through; 1005 / 1006 (no code) become undefined; our own close reports nothing', () => {
    const t = new WsTransport(FakeWs, BASE);
    const a = cb();
    t.open({ ticket: 'tk', subs: [] }, a.c);
    FakeWs.all[0]!.serverClose(CloseCode.SLOW, 'slow');
    const b = cb();
    t.open({ ticket: 'tk', subs: [] }, b.c);
    FakeWs.all[1]!.serverClose(1006);
    const c = cb();
    t.open({ ticket: 'tk', subs: [] }, c.c);
    t.close();
    FakeWs.all[2]!.serverClose(1000);
    expect(a.closes).toEqual([[CloseCode.SLOW, 'slow']]);
    expect(b.closes).toEqual([[undefined, '']]);
    expect(c.closes).toEqual([]);
    expect(FakeWs.all[2]!.closedWith).toEqual([1000, 'client']);
  });
});

describe('SSE transport', () => {
  const SUBS: SubscribeSpec[] = [
    { id: 'agg', channel: 'aggregates', metric: 'count', window: '1m', types: ['a'] },
    { id: 'al', channel: 'alerts' },
  ];

  it('the subscriptions go into subs= (JSON), with the ticket; a resume adds last_event_id', () => {
    const t = new SseTransport(FakeEs, BASE);
    t.open({ ticket: 'tk', subs: SUBS, lastEventId: 'B1.S1.4,2' }, cb().c);
    const u = FakeEs.all[0]!.url;
    expect(u.origin + u.pathname).toBe('https://dash.example.test/v1/realtime/sse');
    expect(JSON.parse(u.searchParams.get('subs')!)).toEqual(SUBS);
    expect(u.searchParams.get('ticket')).toBe('tk');
    expect(u.searchParams.get('last_event_id')).toBe('B1.S1.4,2');
  });

  it('events are frames; the last event id is kept; the close event maps to the same code as on WebSocket', () => {
    const t = new SseTransport(FakeEs, BASE);
    const { c, frames, closes } = cb();
    t.open({ ticket: 'tk', subs: SUBS }, c);
    const es = FakeEs.all[0]!;
    es.serverOpen();
    es.emit(hello);
    es.emit({ type: 'update', sub: 'agg', seq: 2, ts: 0, data: [] }, 'B1.S1.2,1');
    expect(frames.map((f) => f.type)).toEqual(['hello', 'update']);
    expect(t.lastEventId).toBe('B1.S1.2,1');
    es.emit({ type: 'close', code: CloseCode.REAUTH, reason: 'reauth' });
    expect(closes).toEqual([[CloseCode.REAUTH, 'reauth']]);
    expect(closeAction(closes[0]![0]!)).toBe('reconnect_new_ticket');
    expect(es.closed).toBe(true); // closed at once, so the browser does not reconnect on its own
  });

  it("the browser's own retry (cookie resume) is left alone; when it gives up, the transport reports a close", () => {
    const t = new SseTransport(FakeEs, BASE);
    const { c, closes } = cb();
    t.open({ ticket: 'tk', subs: SUBS }, c);
    FakeEs.all[0]!.fail(false);
    expect(closes).toEqual([]);
    FakeEs.all[0]!.fail(true);
    expect(closes).toEqual([[undefined, 'stream failed']]);
  });
});

describe('connection over SSE', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  const setup = () => {
    const getTicket = vi.fn(async (): Promise<TicketResult> => ({
      ok: true,
      ticket: `tk${getTicket.mock.calls.length}`,
    }));
    const conn = new RealtimeConnection({
      transport: () => new SseTransport(FakeEs, BASE),
      getTicket,
      random: () => 0.5,
      sink: { onFrame: () => {}, onState: () => {}, onResyncing: () => {} },
    });
    return { conn, getTicket };
  };

  it('a change of the subscription list opens a new stream with the whole list (one reconnect for a batch)', async () => {
    const { conn, getTicket } = setup();
    conn.subscribe({ id: 'agg', channel: 'aggregates', metric: 'count', window: '1m', types: ['a'] });
    conn.start();
    await vi.advanceTimersByTimeAsync(0);
    FakeEs.all[0]!.serverOpen();
    FakeEs.all[0]!.emit(hello);
    conn.subscribe({ id: 'al', channel: 'alerts' });
    conn.subscribe({ id: 'us', channel: 'usage' });
    await vi.advanceTimersByTimeAsync(100);
    expect(getTicket).toHaveBeenCalledTimes(2);
    expect(FakeEs.all).toHaveLength(2);
    expect(FakeEs.all[0]!.closed).toBe(true);
    const ids = JSON.parse(FakeEs.all[1]!.url.searchParams.get('subs')!).map((s: SubscribeSpec) => s.id);
    expect(ids).toEqual(['agg', 'al', 'us']);
    expect(FakeEs.all[1]!.url.searchParams.has('last_event_id')).toBe(false); // a new list starts from snapshots
  });

  it('when the browser gives up (no session cookie), a new ticket and last_event_id resume the stream', async () => {
    const { conn, getTicket } = setup();
    conn.subscribe({ id: 'agg', channel: 'aggregates', metric: 'count', window: '1m', types: ['a'] });
    conn.start();
    await vi.advanceTimersByTimeAsync(0);
    const es = FakeEs.all[0]!;
    es.serverOpen();
    es.emit(hello, 'B1.S1.0');
    es.emit(
      {
        type: 'snapshot',
        sub: 'agg',
        seq: 1,
        ts: 0,
        window: '1m',
        metric: 'count',
        rate_hz: 4,
        data: [],
        truncated: false,
      },
      'B1.S1.1',
    );
    es.fail(true);
    await vi.advanceTimersByTimeAsync(conn.current.retryInMs! + 1);
    expect(getTicket).toHaveBeenCalledTimes(2);
    expect(FakeEs.all[1]!.url.searchParams.get('last_event_id')).toBe('B1.S1.1');
    expect(FakeEs.all[1]!.url.searchParams.get('ticket')).toBe('tk2'); // a new ticket: the first one was used
  });
});
