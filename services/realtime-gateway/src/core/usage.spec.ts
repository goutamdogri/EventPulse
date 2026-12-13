// Step 10.2: the usage channel. The store's per-second diff of the daily counters (first read, day boundary, reset,
// Redis down -> null, never 0), the poller (one pipeline per second, only subscribed tenants), and the channel through
// the subscription index (snapshot of the window, new seconds as updates, removes, tenant isolation).
import type { UsageRead } from '../state/usage-store.js';
import { UsageStore } from '../state/usage-store.js';
import { SeriesStore } from '../state/series-store.js';
import type { UsageRedis } from '../source/usage.js';
import { UsagePoller } from '../source/usage.js';
import type { Transport } from '../transport/types.js';
import { Session } from './session.js';
import { SubscriptionIndex } from './subscriptions.js';

const S = 1000;
const T0 = Date.parse('2026-12-13T23:59:50Z');
const DAY = '20261213';
const r = (allowed: number, denied = 0, payload = 0): UsageRead => ({ allowed, denied, payload });

describe('UsageStore (per-second diff of daily counters)', () => {
  it('first read is the baseline; then each read is the difference, in the second of the read', () => {
    const st = new UsageStore(120);
    st.record('acme', T0, DAY, r(100, 5, 1));
    expect(st.snapshot('acme')).toEqual([]);
    st.record('acme', T0 + S, DAY, r(130, 9, 1));
    st.record('acme', T0 + 2 * S, DAY, r(130, 9, 3));
    expect(st.snapshot('acme')).toEqual([
      { key: String(T0 + S), ts: T0 + S, accepted: 30, rate_limited: 4, payload_rejected: 0 },
      { key: String(T0 + 2 * S), ts: T0 + 2 * S, accepted: 0, rate_limited: 0, payload_rejected: 2 },
    ]);
  });

  it('UTC day boundary: the new key starts at 0, the sample is the new day\'s counts; a counter that went down is a reset', () => {
    const st = new UsageStore(120);
    st.record('acme', T0, DAY, r(1000, 50));
    st.record('acme', T0 + S, '20261214', r(7, 1));
    st.record('acme', T0 + 2 * S, '20261214', r(3, 4)); // allowed went down: key reset or expired
    expect(st.snapshot('acme').map((x) => [x.accepted, x.rate_limited])).toEqual([[7, 1], [3, 3]]);
  });

  it('Redis down: null samples (never 0), and the first good read after it is null too (no baseline)', () => {
    const st = new UsageStore(120);
    st.record('acme', T0, DAY, r(10));
    st.record('acme', T0 + S, DAY, null);
    st.record('acme', T0 + 2 * S, DAY, r(40));
    st.record('acme', T0 + 3 * S, DAY, r(45));
    expect(st.snapshot('acme').map((x) => x.accepted)).toEqual([null, null, 5]);
  });

  it('window: older seconds are removed and listeners told; forget drops a tenant', () => {
    const st = new UsageStore(10);
    const changes: { sample: unknown; removed: string[] }[] = [];
    st.onChange((c) => changes.push(c));
    for (let i = 0; i <= 12; i++) st.record('acme', T0 + i * S, DAY, r(i));
    expect(st.snapshot('acme')).toHaveLength(10);
    expect(st.snapshot('acme')[0]!.ts).toBe(T0 + 3 * S);
    expect(changes.at(-1)!.removed).toEqual([String(T0 + 2 * S)]);
    st.forget('acme');
    expect(st.size).toBe(0);
  });
});

function fakeRedis(counts: Map<string, number[]>, state = { down: false, pipelines: 0, keys: [] as string[] }) {
  const redis: UsageRedis = {
    pipeline() {
      state.pipelines++;
      const keys: string[] = [];
      const p = {
        hmget(k: string) {
          keys.push(k);
          return p;
        },
        async exec() {
          state.keys.push(...keys);
          if (state.down) throw new Error('connection refused');
          return keys.map((k) => [null, (counts.get(k) ?? [null, null, null]).map((v) => (v === null ? null : String(v)))] as [null, unknown]);
        },
      };
      return p;
    },
  };
  return { redis, state };
}

describe('UsagePoller', () => {
  it('one pipeline per poll, one HMGET per subscribed tenant, nothing without subscribers; unsubscribed tenants forgotten', async () => {
    const counts = new Map<string, number[]>();
    const { redis, state } = fakeRedis(counts);
    const store = new UsageStore(120);
    let tenants = ['acme', 'globex'];
    let now = T0;
    const p = new UsagePoller(redis, store, () => tenants, { clock: () => now });
    counts.set(`usage:{acme}:${DAY}`, [10, 1, 0]);
    await p.poll();
    expect(state.pipelines).toBe(1);
    expect(state.keys).toEqual([`usage:{acme}:${DAY}`, `usage:{globex}:${DAY}`]);
    counts.set(`usage:{acme}:${DAY}`, [25, 4, 0]);
    now += S;
    await p.poll();
    expect(store.snapshot('acme')).toEqual([{ key: String(T0 + S), ts: T0 + S, accepted: 15, rate_limited: 3, payload_rejected: 0 }]);
    expect(store.snapshot('globex').map((x) => x.accepted)).toEqual([0]); // missing key = zeros (nothing ingested)
    tenants = ['acme'];
    now += S;
    await p.poll();
    expect([...store.tenants()]).toEqual(['acme']);
    tenants = [];
    await p.poll();
    expect(state.pipelines).toBe(3);
    expect(store.size).toBe(0);
  });

  it('Redis down: every subscribed tenant gets a null second; the poll never throws', async () => {
    const { redis, state } = fakeRedis(new Map());
    const store = new UsageStore(120);
    let now = T0;
    const polls: boolean[] = [];
    const p = new UsagePoller(redis, store, () => ['acme'], { clock: () => now, onPoll: (_n, ok) => polls.push(ok) });
    await p.poll();
    state.down = true;
    now += S;
    await expect(p.poll()).resolves.toBeUndefined();
    expect(store.snapshot('acme')).toEqual([{ key: String(T0 + S), ts: T0 + S, accepted: null, rate_limited: null, payload_rejected: null }]);
    expect(polls).toEqual([true, false]);
  });
});

function session(tenant: string) {
  const out: any[] = [];
  const t: Transport = { kind: 'ws', send: (f) => out.push(JSON.parse(f)), bufferedBytes: () => 0, close: () => {}, terminate: () => {}, heartbeat: () => {} };
  return { s: new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } }), out };
}
const usageSub = (id: string) => ({ type: 'subscribe' as const, id, channel: 'usage' as const, metric: 'count' as const, window: '', types: [] });

describe('usage channel (step 10.2)', () => {
  function setup(windowS = 120) {
    const usage = new UsageStore(windowS);
    const index = new SubscriptionIndex(new SeriesStore([{ name: '1m', slideMs: 60_000, retain: 3 }]), null, {}, { now: () => T0 + 60 * S, usage });
    return { usage, index };
  }

  it('snapshot = the window so far; each new second is an update; seconds that leave the window are removed', () => {
    const { usage, index } = setup(3);
    usage.record('acme', T0, DAY, r(0));
    usage.record('acme', T0 + S, DAY, r(5, 2));
    const { s, out } = session('acme');
    index.subscribe(s, usageSub('u'));
    expect(out[0]).toMatchObject({ type: 'snapshot', sub: 'u', seq: 1, channel: 'usage', rate_hz: 0, window_s: 3 });
    expect(out[0].data).toEqual([{ key: String(T0 + S), ts: T0 + S, accepted: 5, rate_limited: 2, payload_rejected: 0 }]);
    for (let i = 2; i <= 4; i++) usage.record('acme', T0 + i * S, DAY, r(5 + i, 2 + i));
    expect(out.slice(1).map((f) => [f.type, f.seq, f.data.map((x: any) => x.accepted), f.remove])).toEqual([
      ['update', 2, [2], undefined],
      ['update', 3, [1], undefined],
      ['update', 4, [1], [String(T0 + S)]],
    ]);
  });

  it('tenant isolation: another tenant\'s usage never reaches the subscription; the poller reads only subscribed tenants', () => {
    const { usage, index } = setup();
    const a = session('acme');
    index.subscribe(a.s, usageSub('u'));
    usage.record('globex', T0, DAY, r(1));
    usage.record('globex', T0 + S, DAY, r(9));
    expect(a.out).toHaveLength(1);
    expect([...index.scheduler.usageTenants()]).toEqual(['acme']);
    index.unsubscribe(a.s, 'u');
    expect([...index.scheduler.usageTenants()]).toEqual([]);
  });
});
