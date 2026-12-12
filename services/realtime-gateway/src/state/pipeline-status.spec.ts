import type { AggregateIn } from './series-store.js';
import { PipelineStatus } from './pipeline-status.js';

const T = 1_800_000_000_000;
let now = T;
const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme', type: 'a', window: '1m', window_start: T, window_end: T + 60_000, src_partition: 0, cnt: 1, value_cnt: 0, sum_value: 0,
  min_value: null, max_value: null, version: 2, is_final: false, watermark_ms: null, emitted_at: now, ...o,
});

function setup() {
  now = T;
  const p = new PipelineStatus({ staleMs: 15_000, lagMax: 1000 }, () => now);
  p.setConsumer(0, true);
  return p;
}

describe('PipelineStatus', () => {
  it('no probe ever -> unknown, never live (prober off), even with tenant data flowing', () => {
    const p = setup();
    p.onRecord(rec(), false);
    expect(p.state).toBe('unknown');
    expect(p.probeAgeS()).toBeNull();
  });

  it('probe aggregates -> live; they stop -> stalled after GW_PIPELINE_STALE_MS; they come back -> live', () => {
    const p = setup();
    p.onRecord(rec({ tenant_id: '__probe' }), true);
    expect(p.state).toBe('live');
    now += 15_000;
    expect(p.state).toBe('live');
    now += 1;
    expect(p.state).toBe('stalled');
    expect(p.probeAgeS()).toBeCloseTo(15.001);
    p.onRecord(rec({ tenant_id: '__probe', emitted_at: now }), true);
    expect(p.state).toBe('live');
  });

  it('an old probe replayed at warm-up does not make it live', () => {
    const p = setup();
    p.onRecord(rec({ tenant_id: '__probe', emitted_at: T - 600_000 }), true);
    expect(p.state).toBe('stalled');
  });

  it('the gateway behind its own input -> lagging, whatever the probes say; warm-up not done -> lagging', () => {
    const p = setup();
    p.onRecord(rec({ tenant_id: '__probe' }), true);
    p.setConsumer(1000, true);
    expect(p.state).toBe('lagging');
    p.setConsumer(999, true);
    expect(p.state).toBe('live');
    p.setConsumer(0, false);
    expect(p.state).toBe('lagging');
  });

  it('watermark = min over source partitions of the newest stamped watermark; data age from tenant records only', () => {
    const p = setup();
    p.onRecord(rec({ src_partition: 0, watermark_ms: T - 5000 }), false);
    p.onRecord(rec({ src_partition: 1, watermark_ms: T - 9000 }), false);
    p.onRecord(rec({ src_partition: 1, watermark_ms: T - 12000 }), false); // older: ignored
    p.onRecord(rec({ src_partition: 0, watermark_ms: T - 1000 }), false);
    p.onRecord(rec({ tenant_id: '__probe', emitted_at: T + 999 }), true);
    now = T + 4000;
    expect(p.snapshot()).toEqual({ pipeline: 'live', watermark_ms: T - 9000, last_probe_at: T + 999, last_record_at: T, lag: 0 });
    expect(p.dataAgeS()).toBe(4);
  });

  it('a partition with nothing emitted for 5 min no longer holds the watermark back (idle events.raw partition)', () => {
    const p = setup();
    p.onRecord(rec({ src_partition: 2, watermark_ms: T - 6 * 86_400_000, emitted_at: T - 6 * 86_400_000 }), false); // replayed at warm-up
    p.onRecord(rec({ src_partition: 0, watermark_ms: T - 3000 }), false);
    expect(p.watermark()).toBe(T - 3000);
    now = T + 5 * 60_000;
    expect(p.watermark()).toBe(T - 3000);
    now += 1;
    expect(p.watermark()).toBeNull(); // nothing active
  });
});
