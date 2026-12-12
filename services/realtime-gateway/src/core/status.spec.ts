// Status frames and idle (plan step 6.6), on the broadcaster with fake transports and a fake clock.
import type { AggregateIn } from '../state/series-store.js';
import { SeriesStore } from '../state/series-store.js';
import { FreshnessClient } from '../state/freshness.js';
import { PipelineStatus } from '../state/pipeline-status.js';
import type { Transport } from '../transport/types.js';
import { Session } from './session.js';
import { StatusBroadcaster } from './status.js';
import { SubscriptionIndex } from './subscriptions.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);

function setup(o: { draining?: () => boolean } = {}) {
  let now = T0;
  const clock = () => now;
  const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 10 }]);
  const index = new SubscriptionIndex(store, null, {}, { now: clock });
  const pipeline = new PipelineStatus({ staleMs: 15_000, lagMax: 1000 }, clock);
  pipeline.setConsumer(0, true);
  const freshness = new FreshnessClient({ url: 'x', key: undefined, pollMs: 10_000, timeoutMs: 1 }, {}, clock);
  const sessions: Session[] = [];
  const counts = { change: 0, interval: 0, idle: 0 };
  const b = new StatusBroadcaster(
    { instance: 'gw-t', statusIntervalMs: 5_000, subIdleMs: 30_000 },
    {
      pipeline, freshness, index, sessions: () => sessions, draining: o.draining ?? (() => false), now: clock,
      hooks: { onBroadcast: (c) => counts[c ? 'change' : 'interval']++, onIdle: () => counts.idle++ },
    },
  );
  const conn = (tenant = 'acme') => {
    const out: any[] = [];
    const t: Transport = { kind: 'ws', send: (f) => out.push(JSON.parse(f)), bufferedBytes: () => 0, close: () => {}, terminate: () => {}, heartbeat: () => {} };
    const s = new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } });
    sessions.push(s);
    return { s, out };
  };
  const probe = () => pipeline.onRecord({ tenant_id: '__probe', type: 'freshness_marker', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 0, sum_value: 0, min_value: null, max_value: null, version: 2, is_final: false, watermark_ms: now - 2000, emitted_at: now }, true);
  const rec = (o2: Partial<AggregateIn> = {}): AggregateIn => ({ tenant_id: 'acme', type: 'a', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 0, sum_value: 0, min_value: null, max_value: null, version: 2, is_final: false, watermark_ms: null, emitted_at: now, ...o2 });
  // One tick per second over `ms`, with probes arriving every 5 s unless `probes` is false.
  const run = (ms: number, probes = true) => {
    for (let t = 0; t < ms; t += 1000) {
      now += 1000;
      if (probes && (now - T0) % 5000 === 0) probe();
      b.tick();
    }
  };
  return { b, index, store, pipeline, conn, probe, run, rec, counts, advance: (ms: number) => (now += ms) };
}

describe('status frames', () => {
  it('the frame: pipeline, watermark, probe, data age inputs, gateway, freshness null without a key', () => {
    const x = setup();
    x.probe();
    x.store.apply(x.rec());
    x.pipeline.onRecord(x.rec(), false);
    expect(x.b.frame()).toEqual({
      type: 'status', ts: T0, server_time: T0, pipeline: 'live', watermark_ms: T0 - 2000, last_probe_at: T0, last_record_at: T0,
      gateway: { instance: 'gw-t', draining: false }, freshness: null,
    });
  });

  it('broadcast on every change of pipeline and every 5 s otherwise; the processor stops -> stalled, then live again', () => {
    const x = setup();
    const c = x.conn();
    x.probe();
    x.run(10_000);
    const states = () => c.out.map((f) => f.pipeline);
    expect(states()).toEqual(['live', 'live']); // first tick (+1 s, a change from nothing), then 5 s later (+6 s)
    c.out.length = 0;
    x.run(20_000, false); // no more probes after +10 s
    // +11, +16, +21 by the interval; stalled at +26 (more than 15 s after the last probe), sent at once on the change
    expect(states()).toEqual(['live', 'live', 'live', 'stalled']);
    expect(c.out.at(-1).server_time).toBe(T0 + 26_000);
    expect(x.counts.change).toBe(2);
    c.out.length = 0;
    x.probe();
    x.b.tick();
    expect(states()).toEqual(['live']);
  });

  it('draining shows in the next status, sent at once', () => {
    let draining = false;
    const x = setup({ draining: () => draining });
    const c = x.conn();
    x.probe();
    x.b.tick();
    draining = true;
    x.b.tick();
    expect(c.out.map((f) => f.gateway.draining)).toEqual([false, true]);
  });
});

describe('idle', () => {
  it('once per quiet period while the pipeline is live, cleared by the next update', () => {
    const x = setup();
    const c = x.conn();
    x.index.subscribe(c.s, { type: 'subscribe', id: 's', channel: 'aggregates', metric: 'count', window: '1m', types: ['a'] });
    x.run(29_000);
    expect(c.out.filter((f) => f.type === 'idle')).toEqual([]);
    x.run(10_000);
    expect(c.out.filter((f) => f.type === 'idle')).toEqual([{ type: 'idle', sub: 's', since: T0, ts: T0 + 30_000 }]);
    x.run(60_000);
    expect(c.out.filter((f) => f.type === 'idle')).toHaveLength(1);
    x.store.apply(x.rec({ cnt: 5 }));
    const updatedAt = T0 + 99_000;
    x.run(29_000);
    expect(c.out.filter((f) => f.type === 'idle')).toHaveLength(1);
    x.run(2_000);
    expect(c.out.filter((f) => f.type === 'idle').at(-1)).toMatchObject({ since: updatedAt });
    expect(x.counts.idle).toBe(2);
  });

  it('no idle while the pipeline is not live (quiet because of a failure is not "no new data")', () => {
    const x = setup();
    const c = x.conn();
    x.index.subscribe(c.s, { type: 'subscribe', id: 's', channel: 'aggregates', metric: 'count', window: '1m', types: ['a'] });
    x.run(60_000, false); // never a probe: unknown
    expect(c.out.filter((f) => f.type === 'idle')).toEqual([]);
    expect(c.out.filter((f) => f.type === 'status').every((f) => f.pipeline === 'unknown')).toBe(true);
  });
});
