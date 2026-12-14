import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  CloseCode,
  PROTOCOL_VERSION,
  type HelloFrame,
  type ServerFrame,
  type SnapshotFrame,
  type UpdateFrame,
  type SubscribeFrame,
  type WireUsage,
} from '@eventpulse/realtime-protocol';
import { RealtimeConnection, type ConnectionState, type TicketResult } from './connection';
import { closeFloorMs } from './backoff';
import { MockGateway } from './mock';
import type { OpenRequest, OutgoingFrame, SubscribeSpec, Transport, TransportCallbacks } from './transport';

// The connection core against (a) a scripted transport, for exact close / timing cases, and (b) the in-page mock
// gateway, whose faults are the plan's scenarios. Fake timers drive both; Date is faked too.

const AGG: SubscribeSpec = { id: 'agg', channel: 'aggregates', metric: 'count', window: '1m', types: ['order.placed'] };

const hello = (over: Partial<HelloFrame> = {}): HelloFrame => ({
  type: 'hello',
  protocol: PROTOCOL_VERSION,
  session: 'S1',
  boot: 'B1',
  instance: 'gw-a',
  heartbeat_ms: 15_000,
  max_hz: 4,
  server_time: Date.now(),
  limits: { max_subs: 20, max_types_per_sub: 50, max_frame_bytes: 4096, client_msg_rate: 20 },
  ...over,
});

/** A transport the test plays the server for. */
class Scripted implements Transport {
  static all: Scripted[] = [];
  readonly kind = 'ws' as const;
  readonly bidirectional: boolean = true;
  cb!: TransportCallbacks;
  req!: OpenRequest;
  sent: OutgoingFrame[] = [];
  closed = false;
  open(req: OpenRequest, cb: TransportCallbacks) {
    this.req = req;
    this.cb = cb;
    Scripted.all.push(this);
  }
  send(f: OutgoingFrame) {
    this.sent.push(f);
  }
  close() {
    this.closed = true;
  }
  frame(f: ServerFrame) {
    this.cb.onFrame(f);
  }
}
const lastScripted = () => Scripted.all.at(-1)!;

function setup(opts: { transport?: () => Transport; ticket?: () => Promise<TicketResult> } = {}) {
  const frames: ServerFrame[] = [];
  const states: ConnectionState[] = [];
  const resyncing: [string, boolean][] = [];
  const getTicket = vi.fn(opts.ticket ?? (async (): Promise<TicketResult> => ({ ok: true, ticket: 't' })));
  const conn = new RealtimeConnection({
    transport: opts.transport ?? (() => new Scripted()),
    getTicket,
    random: () => 0.5,
    sink: {
      onFrame: (f) => frames.push(f),
      onState: (s) => states.push(s),
      onResyncing: (sub, on) => resyncing.push([sub, on]),
    },
  });
  return { conn, frames, states, resyncing, getTicket };
}

const tick = (ms = 0) => vi.advanceTimersByTimeAsync(ms);

beforeEach(() => {
  vi.useFakeTimers({ now: new Date('2026-12-13T10:00:30Z') });
  Scripted.all = [];
});
afterEach(() => {
  vi.useRealTimers();
});

describe('connection: lifecycle and close codes', () => {
  it('ticket, connect, hello: open; the subscriptions go out after hello', async () => {
    const { conn, getTicket } = setup();
    conn.subscribe(AGG);
    conn.start();
    await tick();
    expect(getTicket).toHaveBeenCalledTimes(1);
    expect(conn.current.phase).toBe('connecting');
    const t = lastScripted();
    expect(t.req.ticket).toBe('t');
    expect(t.sent).toEqual([]);
    t.frame(hello());
    expect(conn.current.phase).toBe('open');
    expect(conn.current.instance).toBe('gw-a');
    expect(t.sent).toEqual([{ type: 'subscribe', ...AGG }]); // a first connection asks for no resume
  });

  it('every close code follows closeAction: stop for 4003, otherwise a new ticket after backoff', async () => {
    for (const code of Object.values(CloseCode)) {
      Scripted.all = [];
      const { conn, getTicket } = setup();
      conn.start();
      await tick();
      lastScripted().frame(hello());
      lastScripted().cb.onClose(code, 'x');
      if (code === CloseCode.FORBIDDEN) {
        expect(conn.current.phase, `code ${code}`).toBe('stopped');
        expect(conn.current.stopReason).toBe('forbidden');
        await tick(120_000);
        expect(getTicket, `code ${code} must not retry`).toHaveBeenCalledTimes(1);
        continue;
      }
      expect(conn.current.phase, `code ${code}`).toBe('backoff');
      expect(conn.current.retryInMs!).toBeGreaterThanOrEqual(closeFloorMs(code));
      await tick(conn.current.retryInMs! + 1);
      expect(getTicket, `code ${code}: a new ticket`).toHaveBeenCalledTimes(2);
      conn.stop();
    }
  });

  it('4012 (reauth) and an expired ticket mean a new ticket and a reconnect', async () => {
    const { conn, getTicket } = setup();
    conn.start();
    await tick();
    lastScripted().frame(hello());
    lastScripted().cb.onClose(CloseCode.REAUTH, 'session too old');
    expect(conn.current.lastClose?.action).toBe('reconnect_new_ticket');
    await tick(conn.current.retryInMs! + 1);
    expect(getTicket).toHaveBeenCalledTimes(2);
    // a refused handshake (expired ticket: 401 before the upgrade) shows as a close without a code
    lastScripted().cb.onClose(undefined, '');
    expect(conn.current.phase).toBe('backoff');
    await tick(conn.current.retryInMs! + 1);
    expect(getTicket).toHaveBeenCalledTimes(3);
  });

  it('a revoked key: 4010, a new ticket is refused (401), stop; a 429 on the ticket waits Retry-After', async () => {
    const tickets: TicketResult[] = [
      { ok: true, ticket: 't' },
      { ok: false, reason: 'bad_key' },
    ];
    const revoked = setup({ ticket: async () => tickets.shift()! });
    revoked.conn.start();
    await tick();
    lastScripted().frame(hello());
    lastScripted().cb.onClose(CloseCode.REVOKED, 'revoked');
    await tick(revoked.conn.current.retryInMs! + 1);
    expect(revoked.conn.current).toMatchObject({ phase: 'stopped', stopReason: 'bad_key' });

    const bad = setup({ ticket: async () => ({ ok: false, reason: 'bad_key' }) });
    bad.conn.start();
    await tick();
    expect(bad.conn.current).toMatchObject({ phase: 'stopped', stopReason: 'bad_key' });

    const results: TicketResult[] = [
      { ok: false, reason: 'retry', retryAfterMs: 7_000 },
      { ok: true, ticket: 't2' },
    ];
    const limited = setup({ ticket: async () => results.shift()! });
    limited.conn.start();
    await tick();
    expect(limited.conn.current.phase).toBe('backoff');
    expect(limited.conn.current.retryInMs!).toBeGreaterThanOrEqual(7_000);
    await tick(6_900);
    expect(limited.getTicket).toHaveBeenCalledTimes(1);
    await tick(1_200);
    expect(limited.getTicket).toHaveBeenCalledTimes(2);
  });

  it("goaway's reconnect_after_ms is the floor of the reconnect after the 1012", async () => {
    const { conn } = setup();
    conn.start();
    await tick();
    const t = lastScripted();
    t.frame(hello());
    t.frame({ type: 'goaway', reconnect_after_ms: 4_000, ts: Date.now() });
    t.cb.onClose(CloseCode.SERVICE_RESTART, 'restart');
    expect(conn.current.retryInMs!).toBeGreaterThanOrEqual(4_000); // closed early: still no sooner than announced
    expect(conn.current.retryInMs!).toBeLessThan(5_000);

    // the delay counts from the goaway frame: closed 3 s after it, only the last second is left
    await tick(conn.current.retryInMs! + 1);
    const t2 = lastScripted();
    t2.frame(hello());
    t2.frame({ type: 'goaway', reconnect_after_ms: 4_000, ts: Date.now() });
    await tick(3_000);
    t2.cb.onClose(CloseCode.SERVICE_RESTART, 'restart');
    expect(conn.current.retryInMs!).toBeGreaterThanOrEqual(1_000);
    expect(conn.current.retryInMs!).toBeLessThan(2_000);
  });

  it('no hello within the connect timeout: the attempt is given up and retried', async () => {
    const { conn, getTicket } = setup();
    conn.start();
    await tick(10_001);
    expect(conn.current.phase).toBe('backoff');
    await tick(conn.current.retryInMs! + 1);
    expect(getTicket).toHaveBeenCalledTimes(2);
  });

  it('offline: no frame for 2 x heartbeat_ms closes and reconnects; a status every few seconds keeps it open', async () => {
    const quiet = setup();
    quiet.conn.start();
    await tick();
    lastScripted().frame(hello({ heartbeat_ms: 1_000 }));
    await tick(1_900);
    expect(quiet.conn.current.phase).toBe('open');
    await tick(1_200);
    expect(quiet.conn.current.phase).toBe('backoff');
    expect(quiet.conn.current.lastClose?.reason).toMatch(/offline/);

    Scripted.all = [];
    const talking = setup();
    talking.conn.start();
    await tick();
    const t = lastScripted();
    t.frame(hello({ heartbeat_ms: 1_000 }));
    for (let i = 0; i < 20; i++) {
      await tick(900);
      t.frame({ type: 'pong', server_time: Date.now() });
    }
    expect(talking.conn.current.phase).toBe('open');
    // the client pings at heartbeat / 2 on WebSocket, so the server's pong keeps a quiet connection talking
    expect(t.sent.filter((f) => f.type === 'ping').length).toBeGreaterThan(10);
  });

  it('the clock offset comes from ts / server_time', async () => {
    const { conn } = setup();
    conn.start();
    await tick();
    lastScripted().frame(hello({ server_time: Date.now() + 2_500 }));
    expect(conn.clock.offset).toBe(2_500);
    expect(conn.gatewayNow()).toBe(Date.now() + 2_500);
  });
});

describe('connection: sequence, resume, resync (scripted)', () => {
  const snap = (seq: number, reason?: 'client'): ServerFrame => ({
    type: 'snapshot',
    sub: 'agg',
    seq,
    ts: Date.now(),
    window: '1m',
    metric: 'count',
    rate_hz: 4,
    data: [],
    truncated: false,
    ...(reason ? { reason } : {}),
  });
  const upd = (seq: number): ServerFrame => ({ type: 'update', sub: 'agg', seq, ts: Date.now(), data: [] });

  it('after a reconnect every subscribe carries resume {previous session, boot, last seq}; resumed continues', async () => {
    const { conn, frames } = setup();
    conn.subscribe(AGG);
    conn.start();
    await tick();
    let t = lastScripted();
    t.frame(hello());
    t.frame(snap(1));
    t.frame(upd(2));
    t.frame(upd(3));
    t.cb.onClose(undefined, 'network');
    await tick(conn.current.retryInMs! + 1);
    t = lastScripted();
    t.frame(hello({ session: 'S2' }));
    expect(t.sent[0]).toEqual({ type: 'subscribe', ...AGG, resume: { session: 'S1', boot: 'B1', seq: 3 } });
    t.frame({ type: 'resumed', sub: 'agg', from: 3 });
    t.frame(upd(3)); // overlap: ignored
    t.frame(upd(4));
    expect(conn.lastSeq('agg')).toBe(4);
    expect(frames.filter((f) => f.type === 'update').map((f) => (f as { seq: number }).seq)).toEqual([2, 3, 4]);
  });

  it('a skipped seq sends exactly one resync; nothing is applied until the new snapshot', async () => {
    const { conn, frames, resyncing } = setup();
    conn.subscribe(AGG);
    conn.start();
    await tick();
    const t = lastScripted();
    t.frame(hello());
    t.frame(snap(1));
    t.frame(upd(2));
    t.frame(upd(4)); // 3 lost
    t.frame(upd(5));
    t.frame(upd(6));
    expect(t.sent.filter((f) => f.type === 'resync')).toEqual([{ type: 'resync', sub: 'agg' }]);
    expect(resyncing).toEqual([['agg', true]]);
    t.frame(snap(7, 'client'));
    t.frame(upd(8));
    expect(resyncing).toEqual([
      ['agg', true],
      ['agg', false],
    ]);
    expect(frames.filter((f) => 'seq' in f).map((f) => (f as { seq: number }).seq)).toEqual([1, 2, 7, 8]);
  });

  it('a server resync replaces the series: resyncing until its snapshot', async () => {
    const { conn, frames, resyncing } = setup();
    conn.subscribe(AGG);
    conn.start();
    await tick();
    const t = lastScripted();
    t.frame(hello());
    t.frame(snap(1));
    t.frame({ type: 'resync', sub: 'agg', seq: 2, ts: Date.now(), reason: 'overflow' });
    t.frame(upd(3)); // no base: ignored
    t.frame({ ...snap(3), reason: 'overflow' } as ServerFrame);
    expect(resyncing).toEqual([
      ['agg', true],
      ['agg', false],
    ]);
    expect(frames.map((f) => f.type)).toEqual(['hello', 'snapshot', 'resync', 'snapshot']);
    expect(t.sent.some((f) => f.type === 'resync')).toBe(false); // the server started it: no request
  });

  it('resync_limited: the request is repeated after the interval while still resyncing', async () => {
    const { conn } = setup();
    conn.subscribe(AGG);
    conn.start();
    await tick();
    const t = lastScripted();
    t.frame(hello());
    t.frame(snap(1));
    t.frame(upd(3));
    t.frame({ type: 'error', code: 'resync_limited', message: 'slow down', sub: 'agg' });
    expect(t.sent.filter((f) => f.type === 'resync')).toHaveLength(1);
    await tick(2_001);
    expect(t.sent.filter((f) => f.type === 'resync')).toHaveLength(2);
  });

  it('unsubscribe is sent and its frames are dropped; a changed spec under the same id replaces it', async () => {
    const { conn, frames } = setup();
    conn.subscribe(AGG);
    conn.start();
    await tick();
    const t = lastScripted();
    t.frame(hello());
    conn.subscribe({ ...AGG, metric: 'sum' });
    expect(t.sent.slice(1)).toEqual([
      { type: 'unsubscribe', id: 'agg' },
      { type: 'subscribe', ...AGG, metric: 'sum' },
    ]);
    conn.unsubscribe('agg');
    expect(t.sent.at(-1)).toEqual({ type: 'unsubscribe', id: 'agg' });
    t.frame(snap(1));
    expect(frames.some((f) => f.type === 'snapshot')).toBe(false);
  });
});

describe('connection: the mock gateway as harness (every fault mode)', () => {
  function withMock(gw = new MockGateway({ random: () => 0.5 })) {
    const sent: OutgoingFrame[] = [];
    const t = setup({
      transport: () => {
        const tr = gw.transport();
        const send = tr.send.bind(tr);
        tr.send = (f) => {
          sent.push(f);
          send(f);
        };
        return tr;
      },
    });
    const ALL: SubscribeSpec[] = [AGG, { id: 'al', channel: 'alerts' }, { id: 'us', channel: 'usage' }];
    for (const s of ALL) t.conn.subscribe(s);
    t.conn.start();
    return { ...t, gw, sent };
  }
  const of = <T extends ServerFrame['type']>(frames: ServerFrame[], type: T, sub?: string) =>
    frames.filter((f) => f.type === type && (sub === undefined || ('sub' in f && f.sub === sub))) as Extract<
      ServerFrame,
      { type: T }
    >[];

  it('connects, snapshots every channel, then updates at no more than rate_hz', async () => {
    const { conn, frames, gw } = withMock();
    await tick(10);
    expect(conn.current.phase).toBe('open');
    expect(of(frames, 'snapshot').map((f) => f.sub)).toEqual(['agg', 'al', 'us']);
    expect(of(frames, 'status')[0]?.pipeline).toBe('live');
    await tick(5_000);
    const n = of(frames, 'update', 'agg').length;
    expect(n).toBeGreaterThan(5);
    expect(n).toBeLessThanOrEqual(4 * 5 + 1);
    gw.dispose();
  });

  it('flood: ten times the traffic, still at most rate_hz frames; usage shows rate-limited events', async () => {
    const { frames, gw } = withMock();
    await tick(10);
    gw.setToggle('flood', true);
    frames.length = 0;
    await tick(5_000);
    expect(of(frames, 'update', 'agg').length).toBeLessThanOrEqual(4 * 5 + 1);
    const limited = of(frames, 'update', 'us')
      .flatMap((f) => f.data as WireUsage[])
      .reduce((a, u) => a + (u.rate_limited ?? 0), 0);
    expect(limited).toBeGreaterThan(0);
    gw.dispose();
  });

  it('stall: status says stalled at once and data stops; idle: data stops and `idle` arrives', async () => {
    const { frames, gw } = withMock(new MockGateway({ random: () => 0.5, idleMs: 3_000 }));
    await tick(1_000);
    gw.setToggle('stall', true);
    await tick(1);
    expect(of(frames, 'status').at(-1)?.pipeline).toBe('stalled');
    await tick(1_000); // the last ingest tick's change flushes
    frames.length = 0;
    await tick(5_000);
    expect(of(frames, 'update', 'agg')).toHaveLength(0);
    expect(of(frames, 'idle')).toHaveLength(0); // stalled is not idle
    gw.setToggle('stall', false);
    gw.setToggle('idle', true);
    frames.length = 0;
    await tick(4_000); // quiet since the stall began: idle comes with the first tick, once
    expect(of(frames, 'idle', 'agg')).toHaveLength(1);
    expect(of(frames, 'status').at(-1)?.pipeline).toBe('live');
    gw.dispose();
  });

  it('lag / unknown: status says so and data keeps coming; late: data stops but no idle (stale); silent: nothing', async () => {
    const { frames, gw } = withMock(new MockGateway({ random: () => 0.5, idleMs: 3_000 }));
    await tick(1_000);
    gw.setToggle('lag', true);
    await tick(1);
    expect(of(frames, 'status').at(-1)?.pipeline).toBe('lagging');
    frames.length = 0;
    await tick(2_000);
    expect(of(frames, 'update', 'agg').length).toBeGreaterThan(0);
    gw.setToggle('lag', false);
    gw.setToggle('unknown', true);
    await tick(1);
    expect(of(frames, 'status').at(-1)?.pipeline).toBe('unknown');
    gw.setToggle('unknown', false);
    gw.setToggle('late', true);
    await tick(1_000);
    frames.length = 0;
    await tick(6_000); // longer than idleMs
    expect(of(frames, 'update', 'agg')).toHaveLength(0);
    expect(of(frames, 'idle')).toHaveLength(0); // the gateway does not call it quiet: the client sees stale data
    expect(of(frames, 'status').at(-1)?.pipeline).toBe('live');
    gw.setToggle('late', false);
    gw.setToggle('silent', true);
    await tick(1);
    frames.length = 0;
    await tick(12_000);
    expect(frames).toHaveLength(0); // no status, no heartbeat: the client's offline rule
    gw.dispose();
  });

  it('top: the snapshot carries the top 8 and __other__; drift changes the membership with top_changed', async () => {
    const { conn, frames, gw } = withMock();
    conn.subscribe({ id: 'top', channel: 'aggregates', metric: 'count', window: '1m', types: ['*'], top: 8 });
    await tick(1_000);
    const snap = of(frames, 'snapshot', 'top')[0] as SnapshotFrame;
    expect(snap.top).toHaveLength(8);
    expect(new Set(snap.data.map((c) => c.t))).toEqual(new Set([...snap.top!, '__other__']));
    await tick(12 * 60_000);
    const changes = (of(frames, 'update', 'top') as UpdateFrame[]).filter((f) => f.top_changed);
    expect(changes.length).toBeGreaterThan(0);
    const left = changes.find((f) => f.remove?.length);
    expect(left).toBeDefined(); // a type that left the top goes in remove
    gw.dispose();
  });

  it('drop: the gap is seen, exactly one resync asked, a client snapshot repairs it', async () => {
    const { frames, sent, resyncing, gw } = withMock();
    await tick(1_000);
    gw.trigger('drop');
    // usage updates come once a second (complete seconds): the one after the dropped one can take up to 2 s
    await tick(2_500);
    expect(
      sent
        .filter((f) => f.type === 'resync')
        .map((f) => (f as { sub: string }).sub)
        .sort(),
    ).toEqual(['agg', 'us']);
    expect(
      of(frames, 'snapshot')
        .filter((f) => f.reason === 'client')
        .map((f) => f.sub)
        .sort(),
    ).toEqual(['agg', 'us']);
    expect(resyncing.filter(([s]) => s === 'agg')).toEqual([
      ['agg', true],
      ['agg', false],
    ]);
    gw.dispose();
  });

  it('drop twice within 2 s: resync_limited, retried, repaired', async () => {
    const { frames, sent, gw } = withMock();
    await tick(1_000);
    gw.trigger('drop');
    await tick(600);
    gw.trigger('drop');
    await tick(600);
    expect(of(frames, 'error').some((f) => f.code === 'resync_limited')).toBe(true);
    await tick(3_000);
    const asked = sent.filter((f) => f.type === 'resync' && f.sub === 'agg').length;
    expect(asked).toBeGreaterThanOrEqual(3);
    const last = frames
      .filter((f) => 'sub' in f && f.sub === 'agg' && (f.type === 'snapshot' || f.type === 'update'))
      .at(-1);
    expect(last).toBeDefined();
    gw.dispose();
  });

  it('slow (4009): backs off at least 5 s, then resumes the same session without a snapshot', async () => {
    const { conn, frames, sent, gw } = withMock();
    await tick(2_000);
    const before = conn.lastSeq('agg')!;
    gw.trigger('slow');
    await tick(1);
    expect(conn.current.lastClose?.code).toBe(CloseCode.SLOW);
    expect(conn.current.retryInMs!).toBeGreaterThanOrEqual(5_000);
    frames.length = 0;
    await tick(conn.current.retryInMs! + 50);
    const resub = sent.filter((f): f is SubscribeFrame => f.type === 'subscribe' && f.id === 'agg').at(-1)!;
    expect(resub.resume).toMatchObject({ seq: before });
    expect(of(frames, 'resumed', 'agg')).toEqual([{ type: 'resumed', sub: 'agg', from: before }]);
    expect(of(frames, 'snapshot', 'agg')).toHaveLength(0);
    await tick(1_000);
    expect(conn.lastSeq('agg')!).toBeGreaterThan(before);
    gw.dispose();
  });

  it('kill: goaway, 1012 no sooner than announced, then a snapshot from "another instance"', async () => {
    const { conn, frames, gw } = withMock();
    await tick(1_000);
    gw.trigger('kill');
    await tick(1);
    const goaway = of(frames, 'goaway')[0]!;
    expect(goaway.reconnect_after_ms).toBeGreaterThan(0);
    await tick(goaway.reconnect_after_ms);
    expect(conn.current.lastClose?.code).toBe(CloseCode.SERVICE_RESTART);
    // the server closed when it announced: the client adds only its own jitter, it does not wait the delay twice
    expect(conn.current.retryInMs!).toBeLessThanOrEqual(500);
    frames.length = 0;
    await tick(conn.current.retryInMs! + 50);
    expect(conn.current.phase).toBe('open');
    expect(of(frames, 'snapshot', 'agg')[0]).toMatchObject({ seq: 1, resumed: false, reason: 'other_instance' });
    gw.dispose();
  });
});
