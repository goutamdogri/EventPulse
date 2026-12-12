// Backpressure state machine (plan step 4.6) with a fake transport: the test sets how many bytes are "queued".
import type { AggregateIn } from '../state/series-store.js';
import { SeriesStore } from '../state/series-store.js';
import type { Transport } from '../transport/types.js';
import { Backpressure } from './backpressure.js';
import type { BackpressureConfig, SlowReason } from './backpressure.js';
import { Session } from './session.js';
import { SubscriptionIndex } from './subscriptions.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
const KB = 1024;

const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme', type: 'a', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 1, sum_value: 10,
  min_value: 10, max_value: 10, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
});

function client(tenant = 'acme') {
  const out: any[] = [];
  const st = { buffered: 0, terminated: false, closed: null as null | number };
  const t: Transport = {
    kind: 'ws',
    send: (f) => out.push(JSON.parse(f)),
    bufferedBytes: () => st.buffered,
    close: (code) => (st.closed = code),
    terminate: () => (st.terminated = true),
    heartbeat: () => {},
  };
  return { s: new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } }), out, st };
}
const sub = (id: string, o: Record<string, unknown> = {}) => ({ type: 'subscribe' as const, id, channel: 'aggregates' as const, metric: 'count' as const, window: '1m', types: ['a', 'b'], ...o });
const updates = (out: any[]) => out.filter((f) => f.type === 'update');

const CFG: BackpressureConfig = { enabled: true, highBytes: 100 * KB, lowBytes: 25 * KB, hardBytes: 400 * KB, graceMs: 10_000, pendingMaxCells: 50, totalMaxBytes: 1_000 * KB };

function setup(cfg: Partial<BackpressureConfig> = {}) {
  // Rate 0: every change is one update at once, so the tests control exactly what reaches the policy.
  const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 100 }]);
  const counts = { paused: 0, overflow: 0 };
  const index = new SubscriptionIndex(store, null, { onPendingOverflow: () => counts.overflow++ }, { pendingMaxCells: cfg.pendingMaxCells ?? CFG.pendingMaxCells });
  const sessions: Session[] = [];
  const slow: { s: Session; reason: SlowReason }[] = [];
  const bp = new Backpressure({ ...CFG, ...cfg }, {
    now: Date.now,
    sessions: () => sessions.filter((s) => !s.closed),
    subsOf: (s) => index.subsOf(s),
    resume: (s) => index.resume(s),
    slow: (s, reason) => {
      slow.push({ s, reason });
      if (reason === 'hard') s.terminate();
      else s.close(4009, 'slow');
    },
    hooks: { onPaused: () => counts.paused++ },
  });
  index.backpressure = bp;
  const open = (tenant = 'acme') => {
    const c = client(tenant);
    sessions.push(c.s);
    return c;
  };
  return { store, index, bp, slow, counts, open };
}

beforeEach(() => {
  vi.useFakeTimers({ now: T0 + 10 * M });
});
afterEach(() => {
  vi.useRealTimers();
});

describe('backpressure', () => {
  it('above HIGH: pending accumulates (latest wins); below LOW: exactly one flush frame with the merged pending', () => {
    const { store, index, bp, counts, open } = setup();
    const c = open();
    index.subscribe(c.s, sub('s'));
    store.apply(rec({ cnt: 1, version: 2 }));
    expect(updates(c.out)).toHaveLength(1);
    c.st.buffered = 150 * KB; // the client stops reading
    for (let i = 2; i <= 20; i++) store.apply(rec({ cnt: i, version: 2 * i }));
    store.apply(rec({ type: 'b', cnt: 7 }));
    expect(updates(c.out)).toHaveLength(1); // nothing more sent while paused
    expect(c.s.paused).toBe(true);
    expect(counts.paused).toBe(1);
    const s = [...index.subsOf(c.s)][0];
    expect(s.pending.size).toBe(2); // 20 changes of 2 keys -> 2 pending cells
    bp.check();
    expect(updates(c.out)).toHaveLength(1); // still above LOW
    c.st.buffered = 10 * KB;
    bp.check();
    const ups = updates(c.out);
    expect(ups).toHaveLength(2);
    expect(ups[1].seq).toBe(3);
    expect(ups[1].data.map((d: any) => [d.t, d.v]).sort()).toEqual([['a', 20], ['b', 7]]);
    expect(c.s.paused).toBe(false);
    expect(s.pending.size).toBe(0);
  });

  it('hysteresis: oscillating between LOW and HIGH does not flap', () => {
    const { store, index, bp, counts, open } = setup();
    const c = open();
    index.subscribe(c.s, sub('s'));
    for (let i = 1; i <= 20; i++) {
      c.st.buffered = i % 2 ? 90 * KB : 30 * KB; // between LOW (25) and HIGH (100): never paused
      store.apply(rec({ cnt: i, version: 2 * i }));
      bp.check();
    }
    expect(counts.paused).toBe(0);
    expect(updates(c.out)).toHaveLength(20);
    c.st.buffered = 120 * KB;
    store.apply(rec({ cnt: 21, version: 42 }));
    for (let i = 0; i < 20; i++) {
      c.st.buffered = i % 2 ? 90 * KB : 30 * KB; // paused now: between LOW and HIGH it stays paused
      bp.check();
    }
    expect(counts.paused).toBe(1);
    expect(c.s.paused).toBe(true);
  });

  it('paused longer than the grace -> slow close (grace), with nothing flushed', () => {
    const { store, index, bp, slow, open } = setup();
    const c = open();
    index.subscribe(c.s, sub('s'));
    c.st.buffered = 150 * KB;
    store.apply(rec({ cnt: 1 }));
    vi.advanceTimersByTime(9_000);
    bp.check();
    expect(slow).toHaveLength(0);
    vi.advanceTimersByTime(1_100);
    bp.check();
    expect(slow.map((x) => x.reason)).toEqual(['grace']);
    expect(c.st.closed).toBe(4009);
  });

  it('above HARD -> terminated, on the next frame or the next check', () => {
    const { store, index, bp, slow, open } = setup();
    const a = open();
    const b = open();
    index.subscribe(a.s, sub('s'));
    index.subscribe(b.s, sub('s'));
    a.st.buffered = 500 * KB;
    store.apply(rec({ cnt: 1 }));
    expect(a.st.terminated).toBe(true);
    b.st.buffered = 150 * KB;
    store.apply(rec({ cnt: 2, version: 4 }));
    expect(b.st.terminated).toBe(false);
    b.st.buffered = 500 * KB;
    bp.check();
    expect(b.st.terminated).toBe(true);
    expect(slow.map((x) => x.reason)).toEqual(['hard', 'hard']);
  });

  it('pending overflow -> a server resync, then a fresh snapshot on resume instead of an update', () => {
    const { store, index, bp, counts, open } = setup({ pendingMaxCells: 5 });
    const c = open();
    index.subscribe(c.s, sub('s'));
    c.st.buffered = 150 * KB;
    for (let w = 0; w < 10; w++) store.apply(rec({ window_start: T0 + w * M, window_end: T0 + (w + 1) * M }));
    expect(counts.overflow).toBe(1);
    const s = [...index.subsOf(c.s)][0];
    expect(s.needsSnapshot).toBe(true);
    expect(s.pending.size).toBe(0);
    store.apply(rec({ window_start: T0 + 20 * M, window_end: T0 + 21 * M })); // ignored: the snapshot will have it
    expect(s.pending.size).toBe(0);
    c.st.buffered = 0;
    bp.check();
    const after = c.out.slice(1);
    expect(after.map((f) => [f.type, f.seq, f.reason])).toEqual([['resync', 2, 'overflow'], ['snapshot', 3, 'overflow']]);
    expect(after[1].data).toHaveLength(11);
  });

  it('a subscribe on a paused connection is answered after it resumes', () => {
    const { store, index, bp, open } = setup();
    const c = open();
    index.subscribe(c.s, sub('s1'));
    c.st.buffered = 150 * KB;
    store.apply(rec({ cnt: 1 })); // pauses
    index.subscribe(c.s, sub('s2'));
    expect(c.out.filter((f) => f.sub === 's2')).toHaveLength(0);
    c.st.buffered = 0;
    bp.check();
    const s2 = c.out.filter((f) => f.sub === 's2');
    expect(s2.map((f) => [f.type, f.seq])).toEqual([['snapshot', 1]]);
    expect(s2[0].data[0].v).toBe(1);
  });

  it('removes while paused: an evicted key is in remove; a key that comes back is only in data', () => {
    const { store, index, bp, open } = setup();
    store.apply(rec({ type: 'a', window_start: T0 }));
    const c = open();
    index.subscribe(c.s, sub('s', { types: ['a'] }));
    c.st.buffered = 150 * KB;
    store.apply(rec({ window_start: T0 + 200 * M, window_end: T0 + 201 * M })); // evicts T0 (retain 100)
    c.st.buffered = 0;
    bp.check();
    const u = updates(c.out)[0];
    expect(u.remove).toEqual([`a|${T0}`]);
    expect(u.data.map((d: any) => d.ws)).toEqual([T0 + 200 * M]);
  });

  it('node guard: above the total, the largest buffers are closed first, until under it', () => {
    const { index, bp, slow, open } = setup({ totalMaxBytes: 500 * KB });
    const cs = [10, 300, 50, 250, 80].map((kb) => {
      const c = open();
      index.subscribe(c.s, sub('s'));
      c.st.buffered = kb * KB;
      return c;
    });
    bp.guard(); // total 690 KB > 500: close 300 (-> 390), done
    expect(slow.map((x) => [x.reason, x.s])).toEqual([['node_guard', cs[1].s]]);
    cs[1].st.buffered = 0;
    cs[0].st.buffered = 400 * KB; // 400 + 50 + 250 + 80 = 780: close 400 (-> 380)
    bp.guard();
    expect(slow.slice(1).map((x) => x.s)).toEqual([cs[0].s]);
  });

  it('GW_BACKPRESSURE=off: always send, never pause or close', () => {
    const { store, index, bp, slow, open } = setup({ enabled: false });
    const c = open();
    index.subscribe(c.s, sub('s'));
    c.st.buffered = 10_000 * KB;
    for (let i = 1; i <= 5; i++) store.apply(rec({ cnt: i, version: 2 * i }));
    vi.advanceTimersByTime(60_000);
    bp.check();
    bp.guard();
    expect(updates(c.out)).toHaveLength(5);
    expect(c.s.paused).toBe(false);
    expect(slow).toHaveLength(0);
  });

  it('one paused client does not change what the others get', () => {
    const { store, index, open } = setup();
    const slowC = open();
    const ok = Array.from({ length: 5 }, () => open());
    index.subscribe(slowC.s, sub('s'));
    for (const c of ok) index.subscribe(c.s, sub('s'));
    slowC.st.buffered = 150 * KB;
    for (let i = 1; i <= 10; i++) store.apply(rec({ cnt: i, version: 2 * i }));
    for (const c of ok) expect(updates(c.out).map((u) => u.data[0].v)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    expect(updates(slowC.out)).toHaveLength(0);
  });
});
