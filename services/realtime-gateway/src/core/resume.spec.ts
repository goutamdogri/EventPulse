// Sequencing, resume and resync (plan step 5.6), on the index with fake transports and fake timers.
import { SeqTracker } from '@eventpulse/realtime-protocol';
import type { AggregateIn } from '../state/series-store.js';
import { SeriesStore } from '../state/series-store.js';
import type { Transport } from '../transport/types.js';
import type { ResumeConfig } from './resume.js';
import { Session } from './session.js';
import type { ResumeResult } from './subscriptions.js';
import { SubscriptionIndex } from './subscriptions.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
const BOOT = 'b00t00000001';

const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme', type: 'a', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 1, sum_value: 10,
  min_value: 10, max_value: 10, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
});

function conn(tenant = 'acme') {
  const out: any[] = [];
  const t: Transport = { kind: 'ws', send: (f) => out.push(JSON.parse(f)), bufferedBytes: () => 0, close: () => {}, terminate: () => {}, heartbeat: () => {} };
  const s = new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } });
  return { s, out };
}
const sub = (id: string, o: Record<string, unknown> = {}) => ({ type: 'subscribe' as const, id, channel: 'aggregates' as const, metric: 'count' as const, window: '1m', types: ['a', 'b'], ...o });
const CFG: ResumeConfig = { enabled: true, ttlMs: 30_000, frames: 64, ringBytes: 262_144, maxBytes: 64 * 1024 * 1024 };

function setup(resume: Partial<ResumeConfig> = {}, pendingMaxCells = 1000) {
  const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 100 }]);
  const results: ResumeResult[] = [];
  const resyncs: string[] = [];
  const evicted: string[] = [];
  const index = new SubscriptionIndex(store, null, {
    onResume: (r) => results.push(r),
    onResync: (r) => resyncs.push(r),
    onResumeEvicted: (r) => evicted.push(r),
  }, { boot: BOOT, resume: { ...CFG, ...resume }, pendingMaxCells });
  /** Closes a connection: its subscriptions are detached. */
  const drop = (c: { s: Session }) => {
    c.s.closed = true;
    index.removeSession(c.s, true);
  };
  return { store, index, results, resyncs, evicted, drop };
}

/** The view a client builds from frames with SeqTracker (the shared gap detector). */
function view(frames: any[], id: string, startSeq?: number) {
  const t = new SeqTracker(startSeq);
  const cells = new Map<string, number | null>();
  const gaps: number[] = [];
  for (const f of frames) {
    if (f.sub !== id) continue;
    const a = t.onFrame(f);
    if (a === 'gap') gaps.push(f.seq);
    if (a !== 'apply') continue;
    if (f.type === 'snapshot') cells.clear();
    for (const k of f.remove ?? []) cells.delete(k);
    for (const d of f.data) cells.set(d.key, d.v);
  }
  return { cells: Object.fromEntries(cells), last: t.last, gaps };
}
const stateOf = (index: SubscriptionIndex, c: { s: Session; out: any[] }, id: string) => {
  const probe = conn(c.s.tenant);
  index.subscribe(probe.s, sub('probe', { types: [...index.sub(c.s, id)!.types] }));
  return view(probe.out, 'probe').cells;
};

beforeEach(() => vi.useFakeTimers({ now: T0 + 10 * M }));
afterEach(() => vi.useRealTimers());

describe('sequence numbers', () => {
  it('increase by exactly one per frame of the subscription, whatever its type', () => {
    const { store, index } = setup({}, 2);
    const c = conn();
    index.subscribe(c.s, sub('s'));
    store.apply(rec({ cnt: 1 }));
    expect(index.clientResync(c.s, 's', 0)).toBe('ok');
    store.apply(rec({ cnt: 2, version: 4 }));
    // overflow while queued -> resync + snapshot
    index.queue(index.sub(c.s, 's')!, [{ key: 'a|1', t: 'a', ws: 1, v: 1, f: false }, { key: 'a|2', t: 'a', ws: 2, v: 1, f: false }, { key: 'a|3', t: 'a', ws: 3, v: 1, f: false }], []);
    index.resume(c.s);
    expect(c.out.map((f) => [f.type, f.seq])).toEqual([['snapshot', 1], ['update', 2], ['snapshot', 3], ['update', 4], ['resync', 5], ['snapshot', 6]]);
  });
});

describe('client resync', () => {
  it('a fresh snapshot with the next seq and reason client; rate limited per subscription', () => {
    const { store, index, resyncs } = setup();
    const c = conn();
    index.subscribe(c.s, sub('s'));
    index.subscribe(c.s, sub('t'));
    store.apply(rec({ cnt: 4 }));
    expect(index.clientResync(c.s, 's', 2000)).toBe('ok');
    expect(c.out.at(-1)).toMatchObject({ type: 'snapshot', sub: 's', seq: 3, reason: 'client', data: [{ v: 4 }] });
    expect(index.clientResync(c.s, 's', 2000)).toBe('limited');
    expect(index.clientResync(c.s, 't', 2000)).toBe('ok'); // per subscription
    vi.advanceTimersByTime(2001);
    expect(index.clientResync(c.s, 's', 2000)).toBe('ok');
    expect(index.clientResync(c.s, 'nope', 2000)).toBe('unknown');
    expect(resyncs).toEqual(['client', 'client', 'client']);
  });
});

describe('resume decision table', () => {
  function detachedWith(o: Partial<ResumeConfig> = {}) {
    const x = setup(o);
    const c = conn();
    x.index.subscribe(c.s, sub('s'));
    for (let i = 1; i <= 5; i++) x.store.apply(rec({ cnt: i, version: 2 * i })); // seq 2..6
    x.drop(c);
    return { ...x, c };
  }
  const resume = (c: { s: Session }, seq: number, o: Record<string, unknown> = {}) => sub('s', { resume: { session: c.s.id, boot: BOOT, seq }, ...o });

  it('honored: resumed, the missed frames verbatim, then what changed while detached as one update; no snapshot', () => {
    const { store, index, results, c } = detachedWith();
    store.apply(rec({ cnt: 10, version: 20 }));
    store.apply(rec({ type: 'b', cnt: 3 }));
    const n = conn();
    index.subscribe(n.s, resume(c, 4));
    expect(n.out.map((f) => [f.type, f.seq ?? f.from])).toEqual([['resumed', 4], ['update', 5], ['update', 6], ['update', 7]]);
    expect(n.out.slice(1, 3)).toEqual(c.out.slice(4, 6)); // byte for byte the frames first sent
    expect(n.out[3].data.map((d: any) => [d.t, d.v]).sort()).toEqual([['a', 10], ['b', 3]]);
    expect(results).toEqual(['resumed']);
    // The client that had applied up to 4 ends with the store's state, without a gap.
    const v = view([...c.out.slice(0, 4), ...n.out], 's');
    expect(v.gaps).toEqual([]);
    expect(v.cells).toEqual(stateOf(index, n, 's'));
    // And it keeps getting updates on the new connection.
    store.apply(rec({ cnt: 11, version: 22 }));
    expect(n.out.at(-1)).toMatchObject({ type: 'update', seq: 8, data: [{ v: 11 }] });
    expect(index.resumes.size).toBe(0);
  });

  it('honored at the last seq sent: nothing to replay', () => {
    const { index, results, c } = detachedWith();
    const n = conn();
    index.subscribe(n.s, resume(c, 6));
    expect(n.out.map((f) => f.type)).toEqual(['resumed']);
    expect(results).toEqual(['resumed']);
  });

  it('other boot -> snapshot resumed:false other_instance', () => {
    const { index, results, c } = detachedWith();
    const n = conn();
    index.subscribe(n.s, sub('s', { resume: { session: c.s.id, boot: 'another', seq: 6 } }));
    expect(n.out[0]).toMatchObject({ type: 'snapshot', seq: 1, resumed: false, reason: 'other_instance' });
    expect(results).toEqual(['other_instance']);
  });

  it('unknown session, or after the TTL -> expired', () => {
    const { index, results, evicted, c } = detachedWith();
    const n = conn();
    index.subscribe(n.s, sub('s', { resume: { session: 'nosuchsession0000', boot: BOOT, seq: 6 } }));
    vi.advanceTimersByTime(30_001);
    const m = conn();
    index.subscribe(m.s, resume(c, 6));
    expect([n.out[0].reason, m.out[0].reason]).toEqual(['expired', 'expired']);
    expect(m.out[0]).toMatchObject({ type: 'snapshot', resumed: false });
    expect(results).toEqual(['expired', 'expired']);
    expect(evicted).toEqual(['ttl']);
    // The evicted subscription left its group: only n and m remain in it (same tenant and filter: one group).
    expect(index.scheduler.groupCount).toBe(1);
    expect(index.scheduler.groupOfSub(index.sub(n.s, 's')!)!.members.size).toBe(2);
  });

  it('another tenant presenting the session id -> tenant_mismatch, none of the first tenant data, session left intact', () => {
    const { store, index, results, c } = detachedWith();
    store.apply(rec({ tenant_id: 'globex', cnt: 99 }));
    const thief = conn('globex');
    index.subscribe(thief.s, resume(c, 2));
    expect(thief.out).toHaveLength(1);
    expect(thief.out[0]).toMatchObject({ type: 'snapshot', resumed: false, reason: 'tenant_mismatch', data: [{ v: 99 }] });
    expect(results).toEqual(['tenant_mismatch']);
    const owner = conn('acme');
    index.subscribe(owner.s, resume(c, 6));
    expect(owner.out[0]).toMatchObject({ type: 'resumed' });
  });

  it('another window, metric or types -> spec_changed', () => {
    const { index, results, c } = detachedWith();
    const n = conn();
    index.subscribe(n.s, resume(c, 6, { metric: 'sum' }));
    expect(n.out[0]).toMatchObject({ type: 'snapshot', resumed: false, reason: 'spec_changed' });
    expect(results).toEqual(['spec_changed']);
  });

  it('seq older than the ring, or ahead of what was sent -> gap_too_old', () => {
    const a = detachedWith({ frames: 2 }); // ring keeps seq 5, 6
    const n = conn();
    a.index.subscribe(n.s, resume(a.c, 3));
    expect(n.out[0]).toMatchObject({ type: 'snapshot', resumed: false, reason: 'gap_too_old' });
    const b = detachedWith();
    const m = conn();
    b.index.subscribe(m.s, resume(b.c, 9));
    expect(m.out[0]).toMatchObject({ reason: 'gap_too_old' });
    const ok = detachedWith({ frames: 2 });
    const o = conn();
    ok.index.subscribe(o.s, resume(ok.c, 4)); // the ring starts at 5 = 4 + 1: still honored
    expect(o.out[0]).toMatchObject({ type: 'resumed', from: 4 });
  });

  it('overflowed while detached -> overflow', () => {
    const x = setup({}, 3);
    const c = conn();
    x.index.subscribe(c.s, sub('s'));
    x.drop(c);
    for (let w = 0; w < 5; w++) x.store.apply(rec({ window_start: T0 + w * M, window_end: T0 + (w + 1) * M }));
    const n = conn();
    x.index.subscribe(n.s, sub('s', { resume: { session: c.s.id, boot: BOOT, seq: 1 } }));
    expect(n.out[0]).toMatchObject({ type: 'snapshot', resumed: false, reason: 'overflow', seq: 1 });
    expect(n.out[0].data).toHaveLength(5);
    expect(x.results).toEqual(['overflow']);
  });

  it('detached pending merges latest per key, removes included', () => {
    const { store, index, c } = detachedWith();
    for (let i = 6; i <= 30; i++) store.apply(rec({ cnt: i, version: 2 * i }));
    store.apply(rec({ window_start: T0 + 200 * M, window_end: T0 + 201 * M, cnt: 7 })); // evicts T0 (retain 100)
    const d = index.resumes.get(c.s.id)!;
    const s = d.subs.get('s')!;
    expect([...s.pending.keys()]).toEqual([`a|${T0 + 200 * M}`]);
    expect([...s.pendingRemove]).toEqual([`a|${T0}`]);
  });
});

describe('resume memory bound', () => {
  it('above GW_RESUME_MAX_BYTES the oldest detached sessions are dropped first', () => {
    const { store, index, evicted, drop } = setup({ maxBytes: 1500 });
    const cs = [conn(), conn(), conn()];
    for (const c of cs) index.subscribe(c.s, sub('s'));
    for (let i = 1; i <= 5; i++) store.apply(rec({ cnt: i, version: 2 * i }));
    const ring = index.sub(cs[0].s, 's')!.ringBytes;
    expect(ring).toBeGreaterThan(500); // two fit in 1500, three do not
    expect(2 * ring).toBeLessThanOrEqual(1500);
    drop(cs[0]);
    drop(cs[1]);
    expect(index.resumes.size).toBe(2);
    drop(cs[2]);
    expect(index.resumes.size).toBe(2);
    expect(index.resumes.get(cs[0].s.id)).toBeUndefined();
    expect(index.resumes.get(cs[2].s.id)).toBeDefined();
    expect(evicted).toEqual(['bytes']);
    expect(index.resumes.bytes()).toBeLessThanOrEqual(1500);
  });

  it('the ring is bounded by frames and by bytes', () => {
    const { store, index } = setup({ frames: 4, ringBytes: 400 });
    const c = conn();
    index.subscribe(c.s, sub('s'));
    for (let i = 1; i <= 20; i++) store.apply(rec({ cnt: i, version: 2 * i }));
    const s = index.sub(c.s, 's')!;
    expect(s.ring.length).toBeLessThanOrEqual(4);
    expect(s.ringBytes).toBeLessThanOrEqual(400);
    expect(s.ring.at(-1)!.seq).toBe(s.seq);
  });

  it('GW_RESUME=off: nothing is kept', () => {
    const { store, index, drop } = setup({ enabled: false });
    const c = conn();
    index.subscribe(c.s, sub('s'));
    store.apply(rec());
    expect(index.sub(c.s, 's')!.ring).toHaveLength(0);
    drop(c);
    expect(index.resumes.size).toBe(0);
    expect(index.scheduler.groupCount).toBe(0);
  });
});

describe('property: drops and reconnects in any order', () => {
  it('the client never applies on a wrong base and ends equal to the state (200 seeded rounds)', () => {
    for (let seed = 1; seed <= 200; seed++) {
      let x = seed;
      const rnd = () => ((x = (x * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
      const { store, index, drop } = setup({ frames: 1 + Math.floor(rnd() * 8) });
      let c = conn();
      index.subscribe(c.s, sub('s'));
      const seen: any[] = [...c.out];
      let lost = false; // frames between a drop and the reconnect are not delivered
      let v = 1;
      for (let step = 0; step < 40; step++) {
        const r = rnd();
        if (r < 0.6) {
          v++;
          store.apply(rec({ type: rnd() < 0.5 ? 'a' : 'b', window_start: T0 + Math.floor(rnd() * 3) * M, window_end: T0 + Math.floor(rnd() * 3) * M + M, cnt: v, version: 2 * v }));
        } else if (r < 0.75 && !lost) {
          // The connection dies; frames sent meanwhile (none: it is closed) and the client's last applied seq stays.
          drop(c);
          lost = true;
        } else if (lost) {
          const last = view(seen, 's').last ?? 0;
          const n = conn();
          index.subscribe(n.s, sub('s', { resume: { session: c.s.id, boot: BOOT, seq: last } }));
          c = n;
          lost = false;
        }
        if (!lost) {
          for (const f of c.out) if (!seen.includes(f)) seen.push(f);
        }
      }
      if (lost) {
        const n = conn();
        index.subscribe(n.s, sub('s', { resume: { session: c.s.id, boot: BOOT, seq: view(seen, 's').last ?? 0 } }));
        c = n;
        for (const f of c.out) seen.push(f);
      }
      const result = view(seen, 's');
      expect(result.gaps, `seed ${seed}`).toEqual([]);
      expect(result.cells, `seed ${seed}`).toEqual(stateOf(index, c, 's'));
    }
  });
});
