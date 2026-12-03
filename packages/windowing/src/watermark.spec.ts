import { WatermarkTracker } from './watermark.js';

const opts = { outOfOrdernessMs: 10_000, idleTimeoutMs: 30_000, idleDetection: true, idleAdvance: 'off' as const };

describe('WatermarkTracker', () => {
  it('-Infinity until every active partition had an event; then min over partitions of maxTs - outOfOrderness', () => {
    const w = new WatermarkTracker(opts);
    w.add(0, 0);
    w.add(1, 0);
    expect(w.compute(0)).toBe(-Infinity);
    w.observe(0, 100_000, 1);
    expect(w.compute(1)).toBe(-Infinity); // partition 1 has said nothing yet
    w.observe(1, 50_000, 2);
    expect(w.compute(2)).toBe(40_000);
    w.observe(1, 200_000, 3);
    expect(w.compute(3)).toBe(90_000); // now partition 0 is the minimum
    expect(w.partitionWatermark(1)).toBe(190_000);
  });

  it('monotonic: an older event never moves it back; neither does a partition joining', () => {
    const w = new WatermarkTracker(opts);
    w.add(0, 0);
    w.observe(0, 100_000, 0);
    expect(w.compute(0)).toBe(90_000);
    w.observe(0, 20_000, 1);
    expect(w.compute(1)).toBe(90_000);
    w.add(1, 1); // a new partition at -Infinity: the minimum drops, the watermark does not
    expect(w.compute(2)).toBe(90_000);
  });

  it('idle only when silent for idleTimeout AND caught up; idle partitions leave the minimum', () => {
    const w = new WatermarkTracker(opts);
    w.add(0, 0);
    w.add(1, 0);
    w.observe(0, 100_000, 0);
    w.observe(1, 50_000, 0);
    w.observe(0, 300_000, 40_000);
    expect(w.compute(40_000)).toBe(40_000); // partition 1 silent 40 s, but NOT caught up: maybe just slow
    w.setCaughtUp(1, true);
    expect(w.compute(40_000)).toBe(290_000); // silent and caught up: idle, out of the minimum
    expect(w.snapshot().partitions.map((p) => [p.partition, p.idle])).toEqual([[0, false], [1, true]]);
  });

  it('a partition that is caught up but spoke recently is not idle', () => {
    const w = new WatermarkTracker(opts);
    w.add(0, 0);
    w.add(1, 0);
    w.observe(0, 100_000, 10_000);
    w.observe(1, 50_000, 10_000);
    w.setCaughtUp(1, true);
    expect(w.compute(39_999)).toBe(40_000);
    expect(w.compute(40_000)).toBe(90_000);
  });

  it('every partition idle: hold (default) or advance on processing time', () => {
    const hold = new WatermarkTracker(opts);
    const adv = new WatermarkTracker({ ...opts, idleAdvance: 'processing-time' });
    for (const w of [hold, adv]) {
      w.add(0, 0);
      w.observe(0, 100_000, 0);
      w.setCaughtUp(0, true);
      w.compute(0);
    }
    expect(hold.compute(1_000_000)).toBe(90_000);
    expect(adv.compute(1_000_000)).toBe(990_000);
  });

  it('reactivation: rejoins the minimum (cannot pull the watermark back) and reports it was idle', () => {
    const w = new WatermarkTracker(opts);
    w.add(0, 0);
    w.add(1, 0);
    w.observe(0, 100_000, 0);
    w.observe(1, 100_000, 0);
    w.setCaughtUp(1, true);
    w.observe(0, 500_000, 60_000);
    expect(w.compute(60_000)).toBe(490_000);
    expect(w.observe(1, 120_000, 61_000)).toBe(true); // was idle: this event may be late
    expect(w.compute(61_000)).toBe(490_000); // held: monotonic
    expect(w.observe(1, 130_000, 62_000)).toBe(false);
  });

  it('idle detection off: a silent partition freezes the watermark (W4)', () => {
    const w = new WatermarkTracker({ ...opts, idleDetection: false });
    w.add(0, 0);
    w.add(1, 0);
    w.observe(0, 100_000, 0);
    w.observe(1, 50_000, 0);
    w.setCaughtUp(1, true);
    w.observe(0, 900_000, 600_000);
    expect(w.compute(600_000)).toBe(40_000);
  });

  it('rejects negative options; untracked partitions throw', () => {
    expect(() => new WatermarkTracker({ ...opts, outOfOrdernessMs: -1 })).toThrow();
    expect(() => new WatermarkTracker(opts).observe(3, 1, 1)).toThrow(/not tracked/);
  });
});
